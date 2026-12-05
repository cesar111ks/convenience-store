// ============================================================
// server.mjs — 零依赖静态服务器 + 局域网联机 WebSocket 中继
// 用法：node server.mjs [端口]，默认 8123
// 联机协议：纯文本 JSON 广播中继（pose/dmg/shot），不做任何游戏逻辑
// ============================================================
import { createServer } from 'node:http';
import { createHash } from 'node:crypto';
import { networkInterfaces } from 'node:os';
import { readFile } from 'node:fs/promises';
import { extname, join, normalize } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('.', import.meta.url));
const port = Number(process.argv[2] || process.env.PORT) || 8123;

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.mjs': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon',
  '.md': 'text/markdown; charset=utf-8',
};

const server = createServer(async (req, res) => {
  try {
    let path = decodeURIComponent(new URL(req.url, 'http://localhost').pathname);
    if (path === '/who') {   // 诊断：当前连接列表 + 主机是谁
      res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
      res.end(JSON.stringify({ hostId, clients: [...clients].map(c => c.id) }));
      return;
    }
    if (path.endsWith('/')) path += 'index.html';
    const file = join(root, normalize(path));
    // 防目录穿越
    if (!file.startsWith(normalize(root))) {
      res.writeHead(403); res.end('Forbidden'); return;
    }
    const data = await readFile(file);
    res.writeHead(200, {
      'Content-Type': MIME[extname(file).toLowerCase()] || 'application/octet-stream',
      'Cache-Control': 'no-cache',
    });
    res.end(data);
  } catch {
    res.writeHead(404);
    res.end('Not Found');
  }
});

// ---------- 局域网联机：WebSocket 中继（raw RFC6455，零依赖） ----------
// 中继不做游戏逻辑，但做"主机选举"：第一个连接者当主机，世界状态由它广播
const clients = new Set();
let nextConnId = 1;
let hostId = null;
function announceRole() {
  // 广播主机身份用"玩家ID"（客户端比对 myId）；玩家ID未知时退回连接ID
  const hc = [...clients].find(c => c.id === hostId);
  const text = JSON.stringify({ t: 'role', host: hc ? (hc.pid || hc.id) : null });
  for (const c of clients) sendFrame(c.socket, text);
}
function electHost() {
  const first = clients.values().next().value;
  hostId = first ? first.id : null;
  announceRole();
}
function removeConn(conn) {
  clients.delete(conn);
  if (hostId === conn.id) electHost();
}
// 本机局域网 IPv4（发给客户端当权威主机地址）
function lanIp() {
  for (const list of Object.values(networkInterfaces())) {
    for (const it of list || []) {
      if (it.family === 'IPv4' && !it.internal) return it.address;
    }
  }
  return '127.0.0.1';
}
// 应用层心跳：每 5s 发 ping，浏览器自动回 pong；15s 无 pong 判定死连接
// （覆盖进程被杀/断网等收不到 TCP close 事件的场景）
function sendPing(socket) {
  const header = Buffer.alloc(2);
  header[0] = 0x89; header[1] = 0;
  try { socket.write(header); } catch { /* 忽略写入瞬间断线 */ }
}
setInterval(() => {
  const now = Date.now();
  for (const c of clients) {
    if (now - c.lastPong > 15000) { removeConn(c); c.socket.destroy(); continue; }
    sendPing(c.socket);
  }
}, 5000);
server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) { socket.destroy(); return; }
  const accept = createHash('sha1')
    .update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11')
    .digest('base64');
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\nConnection: Upgrade\r\n' +
    'Sec-WebSocket-Accept: ' + accept + '\r\n\r\n'
  );
  socket.setNoDelay(true);
  const conn = { socket, buf: Buffer.alloc(0), id: 's' + (nextConnId++), lastPong: Date.now(), pid: null };
  clients.add(conn);
  // 告知客户端权威主机地址：file:// 打开的客户端默认 127.0.0.1，拿到这个才能填对
  sendFrame(conn.socket, JSON.stringify({ t: 'hello', ip: lanIp(), port: port }));
  if (hostId === null) electHost(); else announceRole();   // 首连立主机；后来者只同步身份
  socket.on('data', d => { conn.buf = Buffer.concat([conn.buf, d]); drain(conn); });
  socket.on('close', () => removeConn(conn));
  socket.on('error', () => removeConn(conn));
});
function sendFrame(socket, text) {
  const payload = Buffer.from(text, 'utf8');
  const len = payload.length;
  let header;
  if (len < 126) { header = Buffer.alloc(2); header[1] = len; }
  else if (len < 65536) { header = Buffer.alloc(4); header[1] = 126; header.writeUInt16BE(len, 2); }
  else { header = Buffer.alloc(10); header[1] = 127; header.writeBigUInt64BE(BigInt(len), 2); }
  header[0] = 0x81;   // FIN + text frame
  socket.write(Buffer.concat([header, payload]));
}
function broadcast(text, except) {
  for (const c of clients) if (c !== except) sendFrame(c.socket, text);
}
function drain(conn) {
  for (;;) {
    if (conn.buf.length < 2) return;
    const op = conn.buf[0] & 0x0f;
    const masked = (conn.buf[1] & 0x80) !== 0;
    let len = conn.buf[1] & 0x7f;
    let off = 2;
    if (len === 126) { if (conn.buf.length < 4) return; len = conn.buf.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (conn.buf.length < 10) return; len = Number(conn.buf.readBigUInt64BE(2)); off = 10; }
    const mask = masked ? conn.buf.subarray(off, off + 4) : null;
    if (masked) off += 4;
    if (conn.buf.length < off + len) return;
    const payload = Buffer.from(conn.buf.subarray(off, off + len));
    if (mask) for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i % 4];
    conn.buf = conn.buf.subarray(off + len);
    if (op === 0x9) { conn.lastPong = Date.now(); continue; }   // ping→回 pong 由浏览器自动完成；这里刷新心跳
    if (op === 0xa) { conn.lastPong = Date.now(); continue; }
    if (op === 0x8) { removeConn(conn); conn.socket.destroy(); return; }
    if (op === 0x1) {
      const text = payload.toString('utf8');
      let obj = null;
      try { obj = JSON.parse(text); } catch { obj = null; }
      if (obj && obj.t === 'hi') {
        conn.pid = obj.id;           // 客户端上报玩家ID；若它是主机，按玩家ID重播身份
        if (conn.id === hostId) announceRole();
        continue;
      }
      if (obj && obj.t === 'requestHost') {
        if (obj.id) conn.pid = obj.id;
        hostId = conn.id;            // 客户端主动接管主机权威
        announceRole();
        continue;
      }
      broadcast(text, conn);
    }
  }
}

server.listen(port, () => {
  console.log(`便利店场景已启动 → http://localhost:${port}（联机中继 ws://本机IP:${port}）`);
});