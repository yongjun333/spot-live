// 틀린그림 1대1 실시간 대결 서버 (Cloudflare Worker + Durable Object)
// 방 하나 = Durable Object 하나. 웹소켓(Hibernation API)으로 두 명을 연결합니다.
import { DurableObject } from 'cloudflare:workers';

const BAD = ['씨발', '시발', '병신', '지랄', '좆', 'ㅅㅂ', 'ㅂㅅ', 'fuck', 'shit', 'sex', '섹스', '개새끼'];
const GRACE_MS = 8000;            // 끊긴 사람이 돌아올 수 있는 시간
const COUNTDOWN_MS = 3500;        // 시작 신호 후 대기
const MAX_GAME_MS = 4 * 60 * 1000; // 한 판 최대 시간
const IDLE_MS = 30 * 60 * 1000;   // 아무도 없으면 정리

const cleanNick = (s) =>
  Array.from(String(s ?? '').normalize('NFC').replace(/[\u0000-\u001f<>&"'`]/g, '').trim()).slice(0, 10).join('');

const fresh = () => ({
  phase: 'lobby', // lobby | playing | done
  players: [null, null], // {dev, nick, online}
  cfg: { n: 10, theme: -1 },
  seed: 0, startAt: 0, endAt: 0,
  claimed: [], score: [0, 0], miss: [0, 0], rematch: [false, false],
  forfeit: null, winner: -2, reason: '', lastActive: Date.now(),
});

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === '/') return new Response('spot-live ok');
    const m = url.pathname.match(/^\/ws\/([A-Z0-9]{4})$/);
    if (!m) return new Response('not found', { status: 404 });
    if (request.headers.get('Upgrade') !== 'websocket') return new Response('expected websocket', { status: 426 });
    return env.ROOM.get(env.ROOM.idFromName(m[1])).fetch(request);
  },
};

export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.s = fresh();
    ctx.blockConcurrencyWhile(async () => {
      this.s = (await ctx.storage.get('s')) || fresh();
    });
    ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong'));
  }

  async fetch() {
    const pair = new WebSocketPair();
    this.ctx.acceptWebSocket(pair[1]);
    return new Response(null, { status: 101, webSocket: pair[0] });
  }

  // ---------- 보조 ----------
  async save() {
    this.s.lastActive = Date.now();
    await this.ctx.storage.put('s', this.s);
    await this.reschedule();
  }
  async reschedule() {
    const s = this.s, t = [s.lastActive + IDLE_MS];
    if (s.phase === 'playing') { t.push(s.endAt); if (s.forfeit) t.push(s.forfeit.at); }
    await this.ctx.storage.setAlarm(Math.min(...t));
  }
  view(slot) {
    const s = this.s, host = s.players.findIndex(Boolean);
    return {
      t: 'state', now: Date.now(), slot, host, phase: s.phase,
      players: s.players.map((p) => (p ? { nick: p.nick, online: p.online } : null)),
      cfg: s.cfg, seed: s.seed, startAt: s.startAt,
      claimed: s.claimed, score: s.score, miss: s.miss, rematch: s.rematch,
      winner: s.winner, reason: s.reason,
    };
  }
  send(ws, o) { try { ws.send(JSON.stringify(o)); } catch {} }
  broadcast() {
    for (const ws of this.ctx.getWebSockets()) {
      const a = ws.deserializeAttachment();
      if (a) this.send(ws, this.view(a.slot));
    }
  }
  begin() {
    const s = this.s;
    s.phase = 'playing';
    s.seed = 1 + Math.floor(Math.random() * 99999);
    s.startAt = Date.now() + COUNTDOWN_MS;
    s.endAt = s.startAt + MAX_GAME_MS;
    s.claimed = []; s.score = [0, 0]; s.miss = [0, 0]; s.rematch = [false, false];
    s.forfeit = null; s.winner = -2; s.reason = '';
  }
  end(winner, reason) {
    const s = this.s;
    s.phase = 'done'; s.winner = winner; s.reason = reason; s.forfeit = null; s.rematch = [false, false];
    s.players.forEach((p, i) => { if (p && !p.online) s.players[i] = null; }); // 끝까지 안 돌아온 사람은 방에서 뺍니다
  }

  // ---------- 메시지 ----------
  async webSocketMessage(ws, raw) {
    if (typeof raw !== 'string' || raw.length > 2000) return;
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;
    const s = this.s;
    let att = ws.deserializeAttachment();

    if (!att) { // 아직 입장 전 → join만 받습니다
      if (m.t !== 'join') return;
      const dev = String(m.dev ?? ''), nick = cleanNick(m.nick);
      if (dev.length < 8 || dev.length > 80) return this.fail(ws, 'bad', '기기 정보가 올바르지 않아요');
      if (!nick) return this.fail(ws, 'nick', '닉네임이 필요해요');
      if (BAD.some((w) => nick.toLowerCase().includes(w))) return this.fail(ws, 'nick', '사용할 수 없는 닉네임이에요');
      let slot = s.players.findIndex((p) => p && p.dev === dev);
      if (slot >= 0) {
        for (const old of this.ctx.getWebSockets()) {
          const oa = old.deserializeAttachment();
          if (old !== ws && oa && oa.slot === slot) { old.serializeAttachment(null); try { old.close(4000, 'replaced'); } catch {} }
        }
        s.players[slot].online = true; s.players[slot].nick = nick;
        if (s.forfeit && s.forfeit.slot === slot) s.forfeit = null;
      } else {
        const used = s.players.filter(Boolean).length;
        if (m.create && used > 0) return this.fail(ws, 'taken', '이미 사용 중인 방 코드예요');
        if (!m.create && used === 0) return this.fail(ws, 'noroom', '그런 방이 없어요. 코드를 다시 확인해 주세요');
        slot = s.players.findIndex((p) => !p);
        if (slot < 0 || s.phase !== 'lobby') return this.fail(ws, 'full', '이미 두 명이 있는 방이에요');
        s.players[slot] = { dev, nick, online: true };
      }
      ws.serializeAttachment({ slot });
      await this.save(); this.broadcast();
      return;
    }

    const slot = att.slot, other = 1 - slot;
    switch (m.t) {
      case 'cfg': {
        if (s.phase !== 'lobby' || slot !== s.players.findIndex(Boolean)) return;
        const n = Number(m.n), th = Number(m.theme);
        if ([3, 5, 7, 9, 10, 11].includes(n)) s.cfg.n = n;
        if (Number.isInteger(th) && th >= -1 && th < 5) s.cfg.theme = th;
        break;
      }
      case 'start': {
        if (s.phase !== 'lobby' || slot !== s.players.findIndex(Boolean)) return;
        if (!(s.players[0]?.online && s.players[1]?.online)) return;
        this.begin();
        break;
      }
      case 'claim': {
        if (s.phase !== 'playing' || Date.now() < s.startAt) return;
        const i = Number(m.i);
        if (!Number.isInteger(i) || i < 0 || i >= s.cfg.n || s.claimed.some((c) => c.i === i)) return;
        s.claimed.push({ i, by: slot });
        s.score[slot]++;
        if (s.score[slot] > s.cfg.n / 2) this.end(slot, 'clinch');
        else if (s.claimed.length === s.cfg.n) this.end(s.score[0] === s.score[1] ? -1 : (s.score[0] > s.score[1] ? 0 : 1), 'all');
        break;
      }
      case 'miss': {
        if (s.phase !== 'playing' || Date.now() < s.startAt) return;
        s.miss[slot]++;
        break;
      }
      case 'rematch': {
        if (s.phase !== 'done') return;
        s.rematch[slot] = true;
        if (s.players[0]?.online && s.players[1]?.online && s.rematch[0] && s.rematch[1]) this.begin();
        break;
      }
      case 'leave': return this.drop(ws, true);
      default: return;
    }
    await this.save(); this.broadcast();
  }

  fail(ws, code, msg) { this.send(ws, { t: 'err', code, msg }); try { ws.close(4001, code); } catch {} }

  async drop(ws, explicit = false) {
    const att = ws.deserializeAttachment();
    try { ws.close(1000, 'bye'); } catch {}
    if (!att) return;
    ws.serializeAttachment(null);
    const s = this.s, slot = att.slot;
    if (!s.players[slot]) return;
    // 같은 자리의 다른 연결이 살아 있으면 무시
    for (const o of this.ctx.getWebSockets()) { const a = o.deserializeAttachment(); if (o !== ws && a && a.slot === slot) return; }
    if (s.phase === 'playing' && explicit) {
      s.players[slot].online = false;
      this.end(1 - slot, 'forfeit'); // 일부러 나가면 바로 기권패
    } else if (s.phase === 'playing') {
      s.players[slot].online = false;
      s.forfeit = { slot, at: Date.now() + GRACE_MS };
    } else {
      s.players[slot] = null;
      if (s.phase === 'done') { s.phase = 'lobby'; s.rematch = [false, false]; s.winner = -2; s.claimed = []; s.score = [0, 0]; }
      if (!s.players.some(Boolean)) { const keep = Date.now(); Object.assign(s, fresh(), { lastActive: keep }); }
    }
    await this.save(); this.broadcast();
  }

  async webSocketClose(ws) { await this.drop(ws); }
  async webSocketError(ws) { await this.drop(ws); }

  async alarm() {
    const s = this.s, now = Date.now();
    if (s.phase === 'playing') {
      if (s.forfeit && now >= s.forfeit.at) { this.end(1 - s.forfeit.slot, 'forfeit'); await this.save(); this.broadcast(); return; }
      if (now >= s.endAt) { this.end(s.score[0] === s.score[1] ? -1 : (s.score[0] > s.score[1] ? 0 : 1), 'timeout'); await this.save(); this.broadcast(); return; }
    }
    if (this.ctx.getWebSockets().length === 0 && now - s.lastActive >= IDLE_MS) {
      await this.ctx.storage.deleteAll(); this.s = fresh(); return;
    }
    await this.reschedule();
  }
}
