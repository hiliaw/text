/**
 * GhostMesh Cloud Server v4
 * Serves index.html + handles WebSocket signaling.
 * Deploy free: Railway, Render, Fly.io
 */

const http      = require('http');
const WebSocket = require('ws');
const fs        = require('fs');
const path      = require('path');
const os        = require('os');

const PORT = process.env.PORT || 3000;
const HTML = fs.readFileSync(path.join(__dirname, 'index.html'));

const rooms = new Map(); // roomCode -> Map(peerID -> ws)

const httpServer = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/index.html') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
    res.end(HTML);
    return;
  }
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size }));
    return;
  }
  res.writeHead(404); res.end('Not found');
});

const wss = new WebSocket.Server({ server: httpServer });

wss.on('connection', (ws) => {
  let peerID = null, room = null;

  ws.on('message', raw => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    switch (msg.type) {
      case 'join': {
        if (!msg.roomCode || !msg.peerID) return;
        peerID = msg.peerID;
        room   = msg.roomCode.toUpperCase();
        if (!rooms.has(room)) rooms.set(room, new Map());
        const r = rooms.get(room);
        ws.send(JSON.stringify({ type: 'room_peers', peers: [...r.keys()] }));
        bcast(room, peerID, { type: 'peer_joined', peerID });
        r.set(peerID, ws);
        log('JOIN  ' + peerID.slice(0,8) + ' -> ' + room + ' (' + r.size + ' peers)');
        break;
      }
      case 'announce':
        if (room) bcast(room, peerID, { type: 'announce', from: peerID, codename: msg.codename, pubKey: msg.pubKey });
        break;
      case 'relay': {
        if (!room || !msg.to) return;
        const r = rooms.get(room); if (!r) return;
        const tw = r.get(msg.to);
        if (tw && tw.readyState === WebSocket.OPEN) {
          tw.send(JSON.stringify({ type: 'relay', from: peerID, payload: msg.payload }));
        }
        break;
      }
      case 'group_relay':
        if (room) bcast(room, peerID, { type: 'group_relay', from: peerID, payload: msg.payload });
        break;
      case 'ping':
        ws.send(JSON.stringify({ type: 'pong' })); break;
    }
  });

  ws.on('close', () => {
    if (!room || !peerID) return;
    const r = rooms.get(room);
    if (r) {
      r.delete(peerID);
      if (r.size === 0) rooms.delete(room);
      else bcast(room, peerID, { type: 'peer_left', peerID });
    }
    log('LEAVE ' + (peerID||'?').slice(0,8));
  });

  ws.on('error', () => {});
});

function bcast(roomCode, fromID, msg) {
  const r = rooms.get(roomCode); if (!r) return;
  const d = JSON.stringify(msg);
  for (const [pid, w] of r) {
    if (pid !== fromID && w.readyState === WebSocket.OPEN) w.send(d);
  }
}

function log(msg) {
  console.log('[' + new Date().toTimeString().slice(0,8) + '] ' + msg);
}

httpServer.listen(PORT, '0.0.0.0', () => {
  const ips = Object.values(os.networkInterfaces()).flat()
    .filter(i => i.family === 'IPv4' && !i.internal).map(i => i.address);
  console.log('\n  GhostMesh Cloud Server\n');
  ips.forEach(ip => console.log('  http://' + ip + ':' + PORT));
  console.log('  Port: ' + PORT + '\n');
});
