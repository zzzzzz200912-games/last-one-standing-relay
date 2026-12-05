export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const up = (request.headers.get('Upgrade') || '').toLowerCase();
    if (up !== 'websocket') {
      return new Response('relay ok', { status: 200, headers: { 'content-type': 'text/plain', 'access-control-allow-origin': '*' } });
    }
    const room = (url.searchParams.get('room') || 'default').slice(0, 60);
    const id = env.ROOMS.idFromName(room);
    return env.ROOMS.get(id).fetch(request);
  }
};

export class Room {
  constructor(state, env) { this.state = state; }

  async fetch(request) {
    const pair = new WebSocketPair();
    const client = pair[0], server = pair[1];
    this.state.acceptWebSocket(server);
    server.serializeAttachment({ id: 'p' + crypto.randomUUID().slice(0, 8), joined: false, pres: {} });
    return new Response(null, { status: 101, webSocket: client });
  }

  all(exclude) { return this.state.getWebSockets().filter(w => w !== exclude); }
  send(w, o) { try { w.send(JSON.stringify(o)); } catch (e) {} }
  att(w) { try { return w.deserializeAttachment() || {}; } catch (e) { return {}; } }

  webSocketMessage(ws, raw) {
    let m; try { m = JSON.parse(typeof raw === 'string' ? raw : ''); } catch (e) { return; }
    if (!m || typeof m !== 'object') return;
    const a = this.att(ws);
    if (m.t === 'join' && typeof m.room === 'string' && !a.joined) {
      const others = this.all(ws);
      if (others.length >= 12) { this.send(ws, { t: 'full' }); try { ws.close(1000, 'full'); } catch (e) {} return; }
      a.joined = true; ws.serializeAttachment(a);
      this.send(ws, { t: 'hello', me: a.id, peers: others.map(w => { const b = this.att(w); return { peer: b.id, d: b.pres || {} }; }) });
      for (const w of others) this.send(w, { t: 'pres', peer: a.id, d: a.pres || {} });
    } else if (!a.joined) { return; }
    else if (m.t === 'pres' && m.d && typeof m.d === 'object') {
      a.pres = m.d; ws.serializeAttachment(a);
      for (const w of this.all(ws)) this.send(w, { t: 'pres', peer: a.id, d: m.d });
    } else if (m.t === 'emit' && typeof m.type === 'string') {
      for (const w of this.all(ws)) this.send(w, { t: 'ev', type: String(m.type).slice(0, 20), peer: a.id, d: m.d });
    }
  }

  webSocketClose(ws) { this.bye(ws); }
  webSocketError(ws) { this.bye(ws); }

  bye(ws) {
    const a = this.att(ws);
    if (!a.joined) return;
    for (const w of this.all(ws)) this.send(w, { t: 'left', peer: a.id });
  }
}
