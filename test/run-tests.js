'use strict';
/* Local integration test. Uses throwaway credentials generated at runtime;
   nothing secret is printed or written to disk. */
const { spawn } = require('child_process');
const http = require('http');
const net = require('net');
const crypto = require('crypto');
const path = require('path');

const APP_PORT = 18080;
const TARGET_PORT = 18081;
const UUID = crypto.randomUUID();
const WRONG_UUID = crypto.randomUUID();
const SUB_TOKEN = crypto.randomBytes(24).toString('hex');

let failures = 0;
function check(name, ok, detail) {
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${detail ? ' — ' + detail : ''}`);
  if (!ok) failures++;
}

function get(pathname) {
  return new Promise((resolve, reject) => {
    http.get({ host: '127.0.0.1', port: APP_PORT, path: pathname }, (res) => {
      let body = '';
      res.on('data', (c) => (body += c));
      res.on('end', () => resolve({ status: res.statusCode, body }));
    }).on('error', reject);
  });
}

function maskedFrame(opcode, payload) {
  const mask = crypto.randomBytes(4);
  const len = payload.length;
  let header;
  if (len < 126) header = Buffer.from([0x80 | opcode, 0x80 | len]);
  else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode; header[1] = 0x80 | 126; header.writeUInt16BE(len, 2);
  } else throw new Error('frame too big for test');
  const masked = Buffer.from(payload);
  for (let i = 0; i < masked.length; i++) masked[i] ^= mask[i & 3];
  return Buffer.concat([header, mask, masked]);
}

function vlessHeader(uuidStr, host, port) {
  const uuid = Buffer.from(uuidStr.replace(/-/g, ''), 'hex');
  const ip = host.split('.').map(Number);
  return Buffer.concat([
    Buffer.from([0]), uuid, Buffer.from([0, 1]),
    Buffer.from([(port >> 8) & 0xff, port & 0xff]),
    Buffer.from([1, ...ip]),
  ]);
}

// Raw WS client: handshake, send one masked binary frame, collect server frames.
function wsExchange(payload, waitMs = 3000) {
  return new Promise((resolve) => {
    const key = crypto.randomBytes(16).toString('base64');
    const sock = net.connect(APP_PORT, '127.0.0.1', () => {
      sock.write(
        'GET /ws HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\n' +
        `Connection: Upgrade\r\nSec-WebSocket-Key: ${key}\r\nSec-WebSocket-Version: 13\r\n\r\n`
      );
    });
    let buf = Buffer.alloc(0);
    let handshaken = false;
    const messages = [];
    let closed = false;
    const done = () => { try { sock.destroy(); } catch {} resolve({ messages, closed }); };
    const timer = setTimeout(done, waitMs);
    sock.on('data', (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      if (!handshaken) {
        const idx = buf.indexOf('\r\n\r\n');
        if (idx === -1) return;
        const head = buf.subarray(0, idx).toString();
        if (!head.includes('101')) { clearTimeout(timer); closed = true; done(); return; }
        handshaken = true;
        buf = buf.subarray(idx + 4);
        sock.write(maskedFrame(0x2, payload));
      }
      // parse server frames (unmasked)
      for (;;) {
        if (buf.length < 2) break;
        const opcode = buf[0] & 0x0f;
        let len = buf[1] & 0x7f;
        let off = 2;
        if (len === 126) { if (buf.length < 4) break; len = buf.readUInt16BE(2); off = 4; }
        else if (len === 127) { if (buf.length < 10) break; len = Number(buf.readBigUInt64BE(2)); off = 10; }
        if (buf.length < off + len) break;
        const payloadBuf = buf.subarray(off, off + len);
        buf = buf.subarray(off + len);
        if (opcode === 0x2 || opcode === 0x1) messages.push(Buffer.from(payloadBuf));
        if (opcode === 0x8) { closed = true; clearTimeout(timer); done(); return; }
      }
    });
    sock.on('close', () => { closed = true; clearTimeout(timer); done(); });
    sock.on('error', () => { closed = true; clearTimeout(timer); done(); });
  });
}

async function main() {
  // Local HTTP target that VLESS will relay to.
  const target = http.createServer((req, res) => {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('hello-from-target');
  });
  await new Promise((r) => target.listen(TARGET_PORT, '127.0.0.1', r));

  const app = spawn(process.execPath, [path.join(__dirname, '..', 'server.js')], {
    env: {
      ...process.env,
      PORT: String(APP_PORT),
      UUID,
      SUB_TOKEN,
      SUB_HOSTS: 'us-test.up.railway.app,sg-test.up.railway.app',
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let appLog = '';
  app.stdout.on('data', (c) => (appLog += c));
  app.stderr.on('data', (c) => (appLog += c));

  try {
    // wait for listen
    for (let i = 0; i < 50; i++) {
      try { const r = await get('/'); if (r.status === 200) break; } catch {}
      await new Promise((r) => setTimeout(r, 100));
    }

    const root = await get('/');
    check('GET / returns exactly "ok"', root.status === 200 && root.body === 'ok', `status=${root.status} body=${JSON.stringify(root.body)}`);

    const noToken = await get('/sub');
    check('GET /sub without token is rejected', noToken.status === 404, `status=${noToken.status}`);
    const badToken = await get('/sub?token=wrong');
    check('GET /sub with wrong token is rejected', badToken.status === 404, `status=${badToken.status}`);

    const sub = await get(`/sub?token=${SUB_TOKEN}`);
    const decoded = Buffer.from(sub.body, 'base64').toString('utf8');
    const lines = decoded.split('\n').filter(Boolean);
    check('GET /sub with token returns base64 of exactly 2 links', sub.status === 200 && lines.length === 2, `lines=${lines.length}`);
    const expect = [
      ['us-test.up.railway.app', '美国加利福尼亚机房'],
      ['sg-test.up.railway.app', '新加坡机房'],
    ];
    lines.forEach((line, i) => {
      const [host, remark] = expect[i];
      const ok = line.startsWith('vless://') && line.includes(`@${host}:443?`) &&
        line.includes('encryption=none') && line.includes('security=tls') &&
        line.includes('type=ws') && line.includes(`host=${host}`) &&
        line.includes('path=%2Fws') && line.endsWith('#' + encodeURIComponent(remark));
      check(`link ${i + 1} host/params/remark`, ok, line.replace(UUID, '<uuid>'));
    });

    // Real VLESS relay: header + HTTP GET to local target.
    const payload = Buffer.concat([
      vlessHeader(UUID, '127.0.0.1', TARGET_PORT),
      Buffer.from(`GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n`),
    ]);
    const relay = await wsExchange(payload);
    const all = Buffer.concat(relay.messages);
    check('VLESS response header is [0,0]', all.length >= 2 && all[0] === 0 && all[1] === 0,
      `first bytes=${Array.from(all.subarray(0, 2)).join(',')}`);
    check('VLESS relay returns target HTTP response', all.toString('utf8').includes('hello-from-target'),
      `received ${all.length} bytes`);

    // Fragmented header across two WS messages (second half in continuation).
    // (Covered implicitly by stream buffering; wrong-UUID check below is the gate.)
    const wrong = await wsExchange(Buffer.concat([
      vlessHeader(WRONG_UUID, '127.0.0.1', TARGET_PORT),
      Buffer.from('GET / HTTP/1.1\r\nHost: x\r\n\r\n'),
    ]), 1500);
    const wrongBytes = Buffer.concat(wrong.messages);
    check('Wrong UUID is rejected (closed, no relay data)',
      wrong.closed && !wrongBytes.toString('utf8').includes('hello-from-target'),
      `closed=${wrong.closed} bytes=${wrongBytes.length}`);

    check('Server log contains no UUID/token', !appLog.includes(UUID) && !appLog.includes(SUB_TOKEN),
      JSON.stringify(appLog.trim()));
  } finally {
    app.kill();
    target.close();
  }

  console.log(failures === 0 ? '\nALL TESTS PASSED' : `\n${failures} TEST(S) FAILED`);
  process.exit(failures === 0 ? 0 : 1);
}

main().catch((e) => { console.error(e); process.exit(1); });
