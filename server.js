'use strict';
/*
 * Minimal VLESS-over-WebSocket node for Railway. Zero npm dependencies.
 *
 * Secrets come ONLY from environment variables (never commit them):
 *   UUID       (required) VLESS user UUID
 *   SUB_TOKEN  (required for /sub) subscription access token
 *   SUB_HOSTS  (optional) comma-separated public hosts for /sub links,
 *              e.g. "us.example.up.railway.app,sg.example.up.railway.app"
 *   PORT       (optional) listen port, default 8080 (Railway sets this)
 *
 * Routes:
 *   GET /     -> "ok"
 *   GET /sub?token=... -> base64 subscription (fail-closed without token)
 *   WS  /ws   -> VLESS (TCP command only; UDP is rejected cleanly)
 */
const http = require('http');
const net = require('net');
const crypto = require('crypto');

const PORT = (() => {
  const p = Number(process.env.PORT || 8080);
  if (!Number.isInteger(p) || p < 1 || p > 65535) {
    console.error('Invalid PORT environment variable.');
    process.exit(1);
  }
  return p;
})();

function parseUuid(s) {
  if (!s || !/^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/.test(s.trim())) {
    return null;
  }
  return Buffer.from(s.trim().replace(/-/g, ''), 'hex');
}

const UUID_STR = (process.env.UUID || '').trim();
const UUID_BYTES = parseUuid(UUID_STR);
if (!UUID_BYTES) {
  console.error('UUID environment variable is required and must be a valid UUID. Refusing to start.');
  process.exit(1);
}
const SUB_TOKEN = process.env.SUB_TOKEN || '';
const SUB_HOSTS = (process.env.SUB_HOSTS || '')
  .split(',').map((h) => h.trim()).filter(Boolean);
const REMARKS = ['美国加利福尼亚机房', '新加坡机房'];
const IDLE_TIMEOUT_MS = 5 * 60 * 1000;

function tokenOk(given) {
  if (!SUB_TOKEN || !given) return false;
  // Hash both sides so timingSafeEqual always sees equal lengths.
  const a = crypto.createHash('sha256').update(given).digest();
  const b = crypto.createHash('sha256').update(SUB_TOKEN).digest();
  return crypto.timingSafeEqual(a, b);
}

function subscriptionBody(req) {
  let hosts = SUB_HOSTS;
  let remarks = REMARKS;
  if (hosts.length === 0) {
    // Local-testing fallback only: derive from Host header.
    const host = String(req.headers.host || '').split(':')[0];
    if (!host) return null;
    hosts = [host];
    remarks = ['节点'];
  }
  const links = hosts.map((host, i) => {
    const remark = remarks[i] || `节点${i + 1}`;
    const params = new URLSearchParams({
      encryption: 'none',
      security: 'tls',
      type: 'ws',
      host,
      path: '/ws',
    });
    return `vless://${UUID_STR}@${host}:443?${params.toString()}#${encodeURIComponent(remark)}`;
  });
  return Buffer.from(links.join('\n'), 'utf8').toString('base64');
}

const server = http.createServer((req, res) => {
  let url;
  try { url = new URL(req.url, 'http://localhost'); } catch { res.writeHead(400); res.end(); return; }
  if (req.method === 'GET' && url.pathname === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
    return;
  }
  if (req.method === 'GET' && url.pathname === '/sub') {
    if (!tokenOk(url.searchParams.get('token') || '')) {
      // Fail closed: without a correct SUB_TOKEN this endpoint does not exist.
      res.writeHead(404, { 'Content-Type': 'text/plain' });
      res.end('not found');
      return;
    }
    const body = subscriptionBody(req);
    if (!body) { res.writeHead(500); res.end(); return; }
    res.writeHead(200, { 'Content-Type': 'text/plain', 'Cache-Control': 'no-store' });
    res.end(body);
    return;
  }
  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('not found');
});

// ---------- WebSocket (RFC 6455) minimal server ----------
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

function wsAcceptKey(key) {
  return crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
}

function encodeFrame(opcode, payload) {
  const len = payload.length;
  let header;
  if (len < 126) {
    header = Buffer.from([0x80 | opcode, len]);
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode; header[1] = 126; header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode; header[1] = 127; header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, payload]);
}

class WsConnection {
  constructor(socket, onMessage, onClose) {
    this.socket = socket;
    this.onMessage = onMessage;
    this.onClose = onClose;
    this.buf = Buffer.alloc(0);
    this.fragOpcode = null;
    this.frags = [];
    this.closed = false;
    socket.setTimeout(IDLE_TIMEOUT_MS, () => this.destroy());
    socket.on('data', (chunk) => this.feed(chunk));
    socket.on('error', () => this.destroy());
    socket.on('close', () => this.finish());
    socket.on('end', () => this.destroy());
  }
  feed(chunk) {
    this.buf = this.buf.length ? Buffer.concat([this.buf, chunk]) : chunk;
    for (;;) {
      const frame = this.tryParseFrame();
      if (!frame) return;
      if (this.closed) return;
      this.handleFrame(frame);
      if (this.closed) return;
    }
  }
  tryParseFrame() {
    const b = this.buf;
    if (b.length < 2) return null;
    const fin = (b[0] & 0x80) !== 0;
    const opcode = b[0] & 0x0f;
    const masked = (b[1] & 0x80) !== 0;
    let len = b[1] & 0x7f;
    let off = 2;
    if (len === 126) {
      if (b.length < off + 2) return null;
      len = b.readUInt16BE(off); off += 2;
    } else if (len === 127) {
      if (b.length < off + 8) return null;
      const big = b.readBigUInt64BE(off); off += 8;
      if (big > 64n * 1024n * 1024n) { this.close(1009); return null; }
      len = Number(big);
    }
    let maskKey = null;
    if (masked) {
      if (b.length < off + 4) return null;
      maskKey = b.subarray(off, off + 4); off += 4;
    }
    if (b.length < off + len) return null;
    let payload = Buffer.from(b.subarray(off, off + len));
    if (maskKey) {
      for (let i = 0; i < payload.length; i++) payload[i] ^= maskKey[i & 3];
    }
    this.buf = b.subarray(off + len);
    return { fin, opcode, payload };
  }
  handleFrame({ fin, opcode, payload }) {
    switch (opcode) {
      case 0x8: // close
        this.close(1000);
        return;
      case 0x9: // ping -> pong
        this.sendRaw(encodeFrame(0xA, payload));
        return;
      case 0xA: // pong
        return;
      case 0x0: // continuation
        if (this.fragOpcode === null) { this.close(1002); return; }
        this.frags.push(payload);
        if (fin) {
          const msg = Buffer.concat(this.frags);
          this.frags = []; this.fragOpcode = null;
          this.onMessage(msg);
        }
        return;
      case 0x1: // text
      case 0x2: // binary
        if (!fin) {
          this.fragOpcode = opcode;
          this.frags = [payload];
          return;
        }
        this.onMessage(payload);
        return;
      default:
        this.close(1002);
    }
  }
  sendRaw(buf) {
    if (this.closed) return false;
    return this.socket.write(buf);
  }
  sendBinary(payload) {
    return this.sendRaw(encodeFrame(0x2, payload));
  }
  close(code) {
    if (this.closed) return;
    const p = Buffer.alloc(2);
    p.writeUInt16BE(code || 1000, 0);
    try { this.socket.write(encodeFrame(0x8, p)); } catch { /* ignore */ }
    this.destroy();
  }
  destroy() {
    if (!this.socket.destroyed) this.socket.destroy();
    this.finish();
  }
  finish() {
    if (this.closed) return;
    this.closed = true;
    if (this.onClose) this.onClose();
  }
}

// ---------- VLESS ----------
function formatIPv6(buf) {
  const parts = [];
  for (let i = 0; i < 16; i += 2) parts.push(buf.readUInt16BE(i).toString(16));
  return parts.join(':');
}

// Returns {headerLen, command, port, host} or null if more bytes are needed.
// Throws on malformed/unauthorized input.
function parseVlessHeader(buf) {
  if (buf.length < 1 + 16 + 1) return null;
  if (buf[0] !== 0) throw new Error('bad version');
  const uuid = buf.subarray(1, 17);
  if (!crypto.timingSafeEqual(Buffer.from(uuid), UUID_BYTES)) throw new Error('unauthorized');
  const addonsLen = buf[17];
  let off = 18 + addonsLen;
  if (buf.length < off + 1 + 2 + 1) return null;
  const command = buf[off]; off += 1;
  const port = buf.readUInt16BE(off); off += 2;
  const addrType = buf[off]; off += 1;
  let host;
  if (addrType === 1) { // IPv4
    if (buf.length < off + 4) return null;
    host = Array.from(buf.subarray(off, off + 4)).join('.');
    off += 4;
  } else if (addrType === 2) { // domain
    if (buf.length < off + 1) return null;
    const dlen = buf[off]; off += 1;
    if (buf.length < off + dlen) return null;
    host = buf.subarray(off, off + dlen).toString('utf8');
    off += dlen;
  } else if (addrType === 3) { // IPv6
    if (buf.length < off + 16) return null;
    host = formatIPv6(buf.subarray(off, off + 16));
    off += 16;
  } else {
    throw new Error('bad address type');
  }
  return { headerLen: off, command, port, host };
}

server.on('upgrade', (req, socket) => {
  let url;
  try { url = new URL(req.url, 'http://localhost'); } catch { socket.destroy(); return; }
  const key = req.headers['sec-websocket-key'];
  if (url.pathname !== '/ws' || !key) {
    socket.write('HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n');
    socket.destroy();
    return;
  }
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${wsAcceptKey(key)}\r\n\r\n`
  );
  socket.setNoDelay(true);

  let headerBuf = Buffer.alloc(0);
  let tcp = null;
  let tcpReady = false;
  let pending = [];
  let responded = false;

  const ws = new WsConnection(socket, (msg) => {
    if (tcp) {
      if (tcpReady) {
        if (!tcp.write(msg)) socket.pause();
      } else {
        pending.push(msg);
      }
      return;
    }
    headerBuf = headerBuf.length ? Buffer.concat([headerBuf, msg]) : msg;
    let parsed;
    try {
      parsed = parseVlessHeader(headerBuf);
    } catch {
      ws.close(1008); // unauthorized / malformed: no details leaked
      return;
    }
    if (!parsed) {
      if (headerBuf.length > 8192) ws.close(1009);
      return;
    }
    if (parsed.command !== 1) {
      // UDP (2) and anything else: not supported by this minimal node.
      ws.close(1008);
      return;
    }
    const rest = headerBuf.subarray(parsed.headerLen);
    headerBuf = Buffer.alloc(0);
    tcp = net.connect({ host: parsed.host, port: parsed.port }, () => {
      tcpReady = true;
      if (!responded) {
        responded = true;
        ws.sendBinary(Buffer.from([0, 0])); // VLESS response: version + no addons
      }
      if (rest.length) tcp.write(rest);
      for (const p of pending) tcp.write(p);
      pending = [];
    });
    tcp.setTimeout(IDLE_TIMEOUT_MS, () => { tcp.destroy(); ws.destroy(); });
    tcp.on('data', (data) => {
      if (!ws.sendBinary(data)) tcp.pause();
    });
    socket.on('drain', () => { if (tcp && !tcp.destroyed) tcp.resume(); });
    tcp.on('drain', () => socket.resume());
    tcp.on('error', () => ws.destroy());
    tcp.on('close', () => ws.destroy());
    tcp.on('end', () => ws.close(1000));
  }, () => {
    if (tcp && !tcp.destroyed) tcp.destroy();
  });
});

server.listen(PORT, () => {
  console.log(`listening on port ${PORT}`);
});
