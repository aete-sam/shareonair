// ShareOnAir — share text & files with devices on the same network.
// Zero dependencies: needs only Node.js 18+.
const http = require('http');
const fs = require('fs');
const fsp = fs.promises;
const path = require('path');
const crypto = require('crypto');
const zlib = require('zlib');
const { Readable } = require('stream');
const { pipeline } = require('stream/promises');

// ---------- Config (override with environment variables) ----------
const PORT = Number(process.env.PORT) || 3000;
const MAX_ROOM_MB = Number(process.env.MAX_ROOM_MB) || 200;         // total storage per network or private room
const MAX_FILE_MB = Number(process.env.MAX_FILE_MB) || MAX_ROOM_MB; // per file: by default, any size that fits in the space above
const MAX_TOTAL_MB = Number(process.env.MAX_TOTAL_MB) || 2048;      // total storage for the whole server (all networks)
const MAX_UPLOADS_TOTAL = Number(process.env.MAX_UPLOADS_TOTAL) || 20; // simultaneous uploads for the whole server
const TTL_HOURS = Number(process.env.TTL_HOURS) || 1;               // auto-delete after
const TRUST_PROXY = process.env.TRUST_PROXY !== '0';                // read X-Forwarded-For (needed on Render/Railway/etc.)
const MAX_TEXT = 100000;                                            // characters
const MAX_DIRECT_MB = Number(process.env.MAX_DIRECT_MB) || 2048;   // largest file sent directly between devices (never stored here)
const MAX_PRIVATE_ROOMS = Number(process.env.MAX_PRIVATE_ROOMS) || 5000; // private rooms open at once

const MAX_FILE = MAX_FILE_MB * 1024 * 1024;
const MAX_DIRECT = MAX_DIRECT_MB * 1024 * 1024;
const MAX_ROOM_BYTES = MAX_ROOM_MB * 1024 * 1024;
const MAX_TOTAL_BYTES = MAX_TOTAL_MB * 1024 * 1024;
const TTL_MS = TTL_HOURS * 3600 * 1000;
const DATA_DIR = path.join(__dirname, 'data');
const ASSETS_DIR = path.join(__dirname, 'public', 'assets');

// ---------- Network detection ----------
function clientIp(req) {
  let ip = req.socket.remoteAddress || '';
  if (TRUST_PROXY) {
    const fwd = req.headers['cf-connecting-ip'] || req.headers['x-forwarded-for'];
    if (fwd) ip = String(fwd).split(',')[0].trim();
  }
  if (ip.startsWith('::ffff:')) ip = ip.slice(7); // IPv4-mapped IPv6
  return ip;
}

function expandIPv6(ip) {
  ip = ip.split('%')[0];
  const parts = ip.split('::');
  const head = parts[0] ? parts[0].split(':') : [];
  if (parts.length === 1) return head.map(p => p.padStart(4, '0')).join(':');
  const tail = parts[1] ? parts[1].split(':') : [];
  const fill = Array(Math.max(0, 8 - head.length - tail.length)).fill('0');
  return [...head, ...fill, ...tail].map(p => p.padStart(4, '0')).join(':');
}

function isPrivate(ip) {
  return /^(10\.|127\.|192\.168\.|169\.254\.|172\.(1[6-9]|2\d|3[01])\.)/.test(ip) ||
    ip === '::1' || /^(fc|fd|fe80)/i.test(ip);
}

// Devices behind the same router share one public IPv4. With IPv6 every device has
// its own address, but they share the same /64 prefix — so we group by that.
function networkKey(ip) {
  if (isPrivate(ip)) return 'local-network'; // server running inside the LAN
  if (ip.includes(':')) return expandIPv6(ip).split(':').slice(0, 4).join(':') + '::/64';
  return ip;
}

// ---------- Rooms (one per network) ----------
const rooms = new Map();
let totalBytes = 0;    // bytes stored + reserved by in-progress uploads, across all networks
let totalUploads = 0;  // uploads in progress, across all networks

const hash = s => crypto.createHash('sha256').update(s).digest('hex').slice(0, 20);
const newRoom = (id, extra) => ({ id, text: '', textUpdated: 0, files: new Map(), bytes: 0, clients: new Set(), peers: new Map(), direct: new Map(), ...extra });

function networkRoom(req) {
  const id = hash(networkKey(clientIp(req)));
  if (!rooms.has(id)) rooms.set(id, newRoom(id));
  return rooms.get(id);
}

// ---------- Direct sharing (Same Wi-Fi only) ----------
// Large files stay on the sender's device. The server only lists them and passes the short messages
// browsers need to connect to each other (WebRTC). The file itself never comes through here.
// Each open page is a "peer" with a random id and a secret key, so nobody can pretend to be someone else.
const PEER_GRACE_MS = 20000; // after a page disconnects, keep its files listed this long in case it reconnects

function connectPeer(room, url, res) {
  const id = url.searchParams.get('peer') || '', key = url.searchParams.get('key') || '';
  if (room.code || !/^[0-9a-f]{16,64}$/.test(id) || !/^[0-9a-f]{32,128}$/.test(key)) return null;
  let peer = room.peers.get(id);
  if (peer && peer.key !== key) return null; // someone else's id
  if (!peer) room.peers.set(id, peer = { key, res: null, timer: null });
  clearTimeout(peer.timer);
  if (peer.res) peer.res.end(); // the same page connected again
  peer.res = res;
  return id;
}

function disconnectPeer(room, id, res) {
  const peer = room.peers.get(id);
  if (!peer || peer.res !== res) return;
  peer.res = null;
  peer.timer = setTimeout(() => {
    room.peers.delete(id);
    let changed = false;
    for (const [fid, f] of room.direct) if (f.from === id) { room.direct.delete(fid); changed = true; }
    if (changed) broadcast(room);
  }, PEER_GRACE_MS);
  peer.timer.unref();
}

// The peer a request comes from, if its id and key match.
const peerOf = (room, body) => { const p = room.peers.get(String(body.peer)); return p && p.key === body.key ? p : null; };

async function handleDirect(req, res, room, p) {
  if (room.code) return send(res, 403, { error: 'Sending directly works on Same Wi-Fi only.' });
  const body = await readJson(req, 64 * 1024).catch(() => ({}));
  const peer = peerOf(room, body);
  if (!peer) return send(res, 403, { error: 'Not connected. Please reload the page.' });

  if (p === '/api/direct') { // list a file this device is sharing
    const size = Number(body.size);
    if (!Number.isInteger(size) || size <= 0) return send(res, 400, { error: 'Missing file size' });
    if (size > MAX_DIRECT) return send(res, 413, { error: `File is larger than ${MAX_DIRECT_MB} MB` });
    if ([...room.direct.values()].filter(f => f.from === body.peer).length >= 200) return send(res, 429, { error: 'Too many files shared directly' });
    const name = path.basename(String(body.name || 'file').replace(/\\/g, '/')).replace(/[\x00-\x1f\x7f]/g, '').slice(0, 200) || 'file';
    const id = 'd' + crypto.randomBytes(9).toString('base64url');
    room.direct.set(id, { id, name, size, uploaded: Date.now(), from: body.peer });
    broadcast(room);
    return send(res, 200, { id });
  }
  if (p === '/api/direct/stop') { // stop sharing one of this device's files
    const f = room.direct.get(String(body.id));
    if (!f || f.from !== body.peer) return send(res, 404, { error: 'File not found' });
    room.direct.delete(f.id);
    broadcast(room);
    return send(res, 200, { ok: true });
  }
  // p === '/api/signal': pass a connection message to another device on the same network
  const to = room.peers.get(String(body.to));
  if (!to || !to.res) return send(res, 404, { error: 'That device is offline.' });
  to.res.write(`event: signal\ndata: ${JSON.stringify({ from: body.peer, data: body.data })}\n\n`);
  return send(res, 200, { ok: true });
}

// ---------- Private rooms (anyone with the code, from any network) ----------
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // no 0/O or 1/I, so codes are easy to read out
const CODE_LENGTH = 6;                                 // 32^6 = about a billion codes
const privateId = code => 'p' + hash('private:' + code);
const cleanCode = raw => String(raw).toUpperCase().replace(/[^A-Z0-9]/g, '');
let privateRooms = 0;

// Counts per network over a time window, to stop people guessing codes or creating endless rooms.
const wrongCodes = new Map(), roomsMade = new Map();
function counter(map, req, ms) {
  const key = networkKey(clientIp(req)), now = Date.now();
  let c = map.get(key);
  if (!c || c.until < now) map.set(key, c = { count: 0, until: now + ms });
  return c;
}

function createPrivateRoom(req) {
  const made = counter(roomsMade, req, 3600 * 1000);
  if (made.count >= 30) return [429, 'Too many private rooms created from your network. Please try again later.'];
  if (privateRooms >= MAX_PRIVATE_ROOMS) return [503, 'The server is busy. Please try again in a little while.'];
  let code;
  do code = Array.from({ length: CODE_LENGTH }, () => CODE_CHARS[crypto.randomInt(CODE_CHARS.length)]).join('');
  while (rooms.has(privateId(code)));
  made.count++; privateRooms++;
  rooms.set(privateId(code), newRoom(privateId(code), { code, touched: Date.now() }));
  return code;
}

// The room a request is for: its private room if it names one with ?room=, otherwise its network's room.
// Gives { room } or { error: [status, message] }.
function findRoom(req, url) {
  const raw = url.searchParams.get('room');
  if (raw === null) return { room: networkRoom(req) };
  const wrong = counter(wrongCodes, req, 15 * 60 * 1000);
  if (wrong.count >= 20) return { error: [429, 'Too many wrong codes. Please wait 15 minutes and try again.'] };
  const code = cleanCode(raw);
  const room = code.length === CODE_LENGTH && rooms.get(privateId(code));
  if (!room) { wrong.count++; return { error: [404, 'No private room with this code. It may have expired.'], noRoom: true }; }
  room.touched = Date.now();
  return { room };
}

function stateOf(room) {
  return {
    text: room.text,
    textUpdated: room.textUpdated,
    files: [...room.files.values(), ...room.direct.values()]
      .sort((a, b) => b.uploaded - a.uploaded)
      .map(({ id, name, size, uploaded, from }) => from ? { id, name, size, uploaded, direct: true, from } : { id, name, size, uploaded }),
    used: room.bytes,
    devices: room.clients.size,
    limits: { maxFile: MAX_FILE, maxDirect: MAX_DIRECT, maxRoom: MAX_ROOM_BYTES, maxText: MAX_TEXT, ttlHours: TTL_HOURS },
  };
}

function broadcast(room) {
  const msg = `data: ${JSON.stringify(stateOf(room))}\n\n`;
  for (const res of room.clients) res.write(msg);
}

// ---------- Helpers ----------
function send(res, code, obj, headers = {}) {
  if (res.headersSent) return;
  const body = JSON.stringify(obj);
  res.writeHead(code, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store', ...headers });
  res.end(body);
}

// Reply to an upload we refuse. Browsers only see the reason if the connection stays open until
// they finish sending, so read and discard the body. Only cut off bodies that are too big or have no size.
function refuse(req, res, code, error, extra = {}) {
  const drain = Number(req.headers['content-length']) <= MAX_FILE;
  send(res, code, { error, ...extra }, drain ? {} : { Connection: 'close' });
  req.resume();
  if (!drain) setTimeout(() => req.destroy(), 5000).unref();
}

function readJson(req, limit) {
  return new Promise((resolve, reject) => {
    let size = 0; const chunks = [];
    req.on('data', c => {
      size += c.length;
      if (size > limit) { reject(new Error('Body too large')); req.destroy(); }
      else chunks.push(c);
    });
    req.on('end', () => { try { resolve(JSON.parse(Buffer.concat(chunks).toString('utf8') || '{}')); } catch (e) { reject(e); } });
    req.on('error', reject);
  });
}

function contentDisposition(name) {
  const ascii = name.replace(/[^\x20-\x7e]|["\\]/g, '_');
  const utf8 = encodeURIComponent(name).replace(/['()*]/g, c => '%' + c.charCodeAt(0).toString(16).toUpperCase());
  return `attachment; filename="${ascii}"; filename*=UTF-8''${utf8}`;
}

// ---------- Handlers ----------
// Why a file of this size can't be uploaded right now: [status, message], or null if it can.
function uploadProblem(room, len) {
  if (!Number.isFinite(len) || len < 0) return [411, 'Missing file size'];
  if (len > MAX_FILE) return [413, `File is larger than ${MAX_FILE_MB} MB`];
  if (room.bytes + len > MAX_ROOM_BYTES) return [507, `${room.code ? 'This room' : 'Network'} storage is full (${MAX_ROOM_MB} MB). Delete some files first.`];
  if (totalBytes + len > MAX_TOTAL_BYTES) return [507, 'The server is full right now. Please try again in a little while.'];
  if (totalUploads >= MAX_UPLOADS_TOTAL) return [503, 'The server is busy. Please try again in a moment.'];
  return null;
}

async function handleUpload(req, res, room) {
  const len = Number(req.headers['content-length']);
  const problem = uploadProblem(room, len);
  if (problem) return refuse(req, res, ...problem);

  let name = 'file';
  try { name = decodeURIComponent(req.headers['x-file-name'] || 'file'); } catch {}
  name = path.basename(name.replace(/\\/g, '/')).replace(/[\x00-\x1f\x7f]/g, '').slice(0, 200) || 'file';

  // Reserve the slot and the space before any await, so parallel requests can't slip past the limits.
  room.bytes += len;
  totalBytes += len;
  totalUploads++;

  const id = crypto.randomBytes(9).toString('base64url');
  const dir = path.join(DATA_DIR, room.id);
  const filePath = path.join(dir, id);
  let released = false;
  const release = ok => {
    if (released) return; released = true;
    totalUploads--;
    if (!ok) { room.bytes -= len; totalBytes -= len; }
  };

  let received = 0, crc = 0; // crc = checksum the ZIP download needs
  try { await fsp.mkdir(dir, { recursive: true }); }
  catch { release(false); return refuse(req, res, 500, 'Storage error'); }
  const out = fs.createWriteStream(filePath);
  req.on('data', c => {
    received += c.length;
    if (received > len) return req.destroy(new Error('Body larger than declared'));
    crc = crc32(c, crc);
  });

  try {
    await pipeline(req, out);
    if (received !== len) throw new Error('Incomplete upload');
  } catch (e) {
    release(false);
    fsp.unlink(filePath).catch(() => {});
    return send(res, 400, { error: 'Upload interrupted' });
  }

  release(true);
  room.files.set(id, { id, name, size: received, crc, uploaded: Date.now(), path: filePath });
  broadcast(room);
  send(res, 200, { ok: true, id });
}

function handleDownload(req, res, room, id) {
  const f = room.files.get(id);
  if (!f) return send(res, 404, { error: 'File not found (it may have expired)' });
  res.writeHead(200, {
    'Content-Type': 'application/octet-stream',
    'Content-Length': f.size,
    'Content-Disposition': contentDisposition(f.name),
    'X-Content-Type-Options': 'nosniff',
    'Cache-Control': 'no-store',
  });
  fs.createReadStream(f.path).on('error', () => res.destroy()).pipe(res);
}

// ---------- Download all (ZIP) ----------
// The ZIP is built while it is being sent: no temp file, and only small pieces in memory.
// Files are stored uncompressed (most shared files are already compressed), which keeps CPU use
// low and lets us tell the browser the exact size up front.
const CRC_TABLE = Array.from({ length: 256 }, (_, n) => {
  for (let k = 0; k < 8; k++) n = n & 1 ? (n >>> 1) ^ 0xedb88320 : n >>> 1;
  return n >>> 0;
});
const crc32 = zlib.crc32 || ((buf, crc) => { // zlib.crc32 is missing in older Node versions
  crc = ~crc;
  for (let i = 0; i < buf.length; i++) crc = (crc >>> 8) ^ CRC_TABLE[(crc ^ buf[i]) & 255];
  return ~crc >>> 0;
});

// File names that are safe to extract on any system, with repeats numbered: "a.txt", "a (1).txt".
function zipNames(files) {
  const used = new Set();
  const next = new Map(); // name -> next number to try
  return files.map(f => {
    let name = f.name.replace(/[<>:"/\\|?*]/g, '_').replace(/[. ]+$/, '') || 'file';
    if (/^(con|prn|aux|nul|com\d|lpt\d)(\.|$)/i.test(name)) name = '_' + name; // reserved on Windows
    const { name: base, ext } = path.parse(name);
    const key = name.toLowerCase();
    let unique = name, n = next.get(key) || 1;
    while (used.has(unique.toLowerCase())) unique = `${base} (${n++})${ext}`;
    next.set(key, n);
    used.add(unique.toLowerCase());
    return unique;
  });
}

// One file's ZIP header. central = its entry in the list at the end of the ZIP (needs its offset).
function zipHeader(e, central, offset) {
  const d = new Date(e.uploaded);
  const h = Buffer.alloc(central ? 46 : 30);
  let o = h.writeUInt32LE(central ? 0x02014b50 : 0x04034b50, 0);
  if (central) o = h.writeUInt16LE(20, o);  // made by: ZIP 2.0
  o = h.writeUInt16LE(20, o);               // needs: ZIP 2.0
  o = h.writeUInt16LE(0x0800, o);           // names are UTF-8
  o = h.writeUInt16LE(0, o);                // stored, not compressed
  o = h.writeUInt16LE(d.getUTCHours() << 11 | d.getUTCMinutes() << 5 | d.getUTCSeconds() >> 1, o);
  o = h.writeUInt16LE(d.getUTCFullYear() - 1980 << 9 | d.getUTCMonth() + 1 << 5 | d.getUTCDate(), o);
  o = h.writeUInt32LE(e.crc, o);
  o = h.writeUInt32LE(e.size, o);           // stored size
  o = h.writeUInt32LE(e.size, o);           // original size
  h.writeUInt16LE(e.zipName.length, o);     // the remaining fields stay 0
  if (central) h.writeUInt32LE(offset, 42);
  return Buffer.concat([h, e.zipName]);
}

async function* zipChunks(entries) {
  const list = [];
  let offset = 0;
  for (const e of entries) {
    const head = zipHeader(e, false);
    list.push(zipHeader(e, true, offset));
    yield head;
    if (e.size) yield* fs.createReadStream(e.path);
    offset += head.length + e.size;
  }
  const central = Buffer.concat(list);
  const end = Buffer.alloc(22);
  end.writeUInt32LE(0x06054b50, 0);
  end.writeUInt16LE(entries.length, 8);
  end.writeUInt16LE(entries.length, 10);
  end.writeUInt32LE(central.length, 12);
  end.writeUInt32LE(offset, 16);
  yield Buffer.concat([central, end]);
}

async function handleDownloadAll(res, room) {
  const files = [...room.files.values()];
  if (!files.length) return send(res, 404, { error: 'No files to download' });
  const names = zipNames(files);
  const entries = files.map((f, i) => ({ ...f, zipName: Buffer.from(names[i]) }));
  const size = entries.reduce((sum, e) => sum + 30 + 46 + 2 * e.zipName.length + e.size, 22);
  // Limits of the basic ZIP format; only reachable if the storage limit is raised a lot.
  if (entries.length > 65535 || size > 0xffffffff) return send(res, 413, { error: 'Too many files for one ZIP' });
  res.writeHead(200, {
    'Content-Type': 'application/zip',
    'Content-Length': size,
    'Content-Disposition': contentDisposition('ShareOnAir-files.zip'),
    'X-Content-Type-Options': 'nosniff',
    'Cache-Control': 'no-store',
  });
  // If the download is cancelled, or a file is deleted part-way, the connection closes and
  // the browser reports a failed download instead of saving a broken ZIP.
  await pipeline(Readable.from(zipChunks(entries), { objectMode: false }), res).catch(() => {});
}

async function deleteFile(room, id) {
  const f = room.files.get(id);
  if (!f) return false;
  room.files.delete(id);
  room.bytes -= f.size;
  totalBytes -= f.size;
  await fsp.unlink(f.path).catch(() => {});
  return true;
}

// The site's pages. The Private room page is the sharing page in room mode.
const PAGES = new Map([['/', 'index.html'], ['/index.html', 'index.html'], ['/private', 'index.html'], ['/about', 'about.html'], ['/contact', 'contact.html']]);

// Sends a small text file from public/.
async function sendFile(res, code, name, type) {
  const body = await fsp.readFile(path.join(__dirname, 'public', name));
  res.writeHead(code, { 'Content-Type': type, 'Content-Length': body.length, 'Cache-Control': 'no-cache' });
  res.end(body);
}

// ---------- Server ----------
const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url, 'http://x');
    const p = url.pathname;
    res.setHeader('X-Frame-Options', 'DENY');
    res.setHeader('Referrer-Policy', 'no-referrer');

    if (req.method === 'GET' && p === '/' && url.searchParams.has('room')) { // old private room links
      res.writeHead(302, { Location: '/private?room=' + encodeURIComponent(url.searchParams.get('room')) });
      return res.end();
    }
    const page = PAGES.get(p);
    if (req.method === 'GET' && page) return await sendFile(res, 200, page, 'text/html; charset=utf-8');
    if (req.method === 'GET' && p === '/health') return send(res, 200, { ok: true });
    const asset = p.match(/^\/assets\/([\w-]+\.(png|css|js))$/);
    if (req.method === 'GET' && asset) {
      const file = path.join(ASSETS_DIR, asset[1]);
      const type = { png: 'image/png', css: 'text/css; charset=utf-8', js: 'text/javascript; charset=utf-8' }[asset[2]];
      // Images rarely change; styles and scripts are checked every time, so updates show straight away
      const cache = asset[2] === 'png' ? 'public, max-age=86400' : 'no-cache';
      return fs.stat(file, (err, st) => {
        if (err || !st.isFile()) return send(res, 404, { error: 'Not found' });
        res.writeHead(200, { 'Content-Type': type, 'Content-Length': st.size, 'Cache-Control': cache });
        fs.createReadStream(file).pipe(res);
      });
    }

    if (req.method === 'GET' && p === '/sitemap.xml') return await sendFile(res, 200, 'sitemap.xml', 'application/xml; charset=utf-8');
    if (req.method === 'GET' && !p.startsWith('/api/')) return await sendFile(res, 404, '404.html', 'text/html; charset=utf-8');

    if (req.method === 'POST' && p === '/api/rooms') {
      const made = createPrivateRoom(req);
      return typeof made === 'string' ? send(res, 200, { code: made }) : send(res, made[0], { error: made[1] });
    }

    const found = findRoom(req, url);
    if (found.error) {
      const [code, error] = found.error;
      const extra = { noRoom: !!found.noRoom };
      if (req.method === 'POST' && p === '/api/upload') return refuse(req, res, code, error, extra);
      return send(res, code, { error, ...extra });
    }
    const room = found.room;

    if (req.method === 'GET' && p === '/api/events') {
      res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-store', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
      res.write('retry: 3000\n\n');
      room.clients.add(res);
      const peerId = connectPeer(room, url, res);
      broadcast(room); // sends state to the new client and updates device count for others
      const ping = setInterval(() => res.write(': ping\n\n'), 25000);
      req.on('close', () => { clearInterval(ping); room.clients.delete(res); if (peerId) disconnectPeer(room, peerId, res); broadcast(room); });
      return;
    }
    if (req.method === 'GET' && p === '/api/state') return send(res, 200, stateOf(room));

    if (req.method === 'POST' && p === '/api/text') {
      const body = await readJson(req, MAX_TEXT * 4 + 1024);
      room.text = String(body.text ?? '').slice(0, MAX_TEXT);
      room.textUpdated = Date.now();
      broadcast(room);
      return send(res, 200, { ok: true });
    }

    // The page asks this before sending a file, so refused files aren't uploaded for nothing.
    if (req.method === 'GET' && p === '/api/upload-check') {
      const problem = uploadProblem(room, Number(url.searchParams.get('size') ?? NaN));
      return problem ? send(res, problem[0], { error: problem[1] }) : send(res, 200, { ok: true });
    }
    if (req.method === 'POST' && p === '/api/upload') return handleUpload(req, res, room);
    if (req.method === 'POST' && ['/api/direct', '/api/direct/stop', '/api/signal'].includes(p)) return await handleDirect(req, res, room, p);

    if (req.method === 'GET' && p === '/api/download-all') return handleDownloadAll(res, room);

    const m = p.match(/^\/api\/files\/([\w-]+)$/);
    if (m && req.method === 'GET') return handleDownload(req, res, room, m[1]);
    if (m && req.method === 'DELETE') {
      if (!(await deleteFile(room, m[1]))) return send(res, 404, { error: 'File not found' });
      broadcast(room);
      return send(res, 200, { ok: true });
    }

    send(res, 404, { error: 'Not found' });
  } catch (e) {
    console.error(e);
    send(res, 500, { error: 'Server error' });
  }
});

// Big files on slow Wi-Fi can take a while — allow up to 30 minutes per request.
server.requestTimeout = 30 * 60 * 1000;

// ---------- Expiry ----------
async function cleanup() {
  const cutoff = Date.now() - TTL_MS;
  for (const map of [wrongCodes, roomsMade]) for (const [k, c] of map) if (c.until < Date.now()) map.delete(k);
  for (const room of rooms.values()) {
    let changed = false;
    for (const f of [...room.files.values()]) if (f.uploaded < cutoff) { await deleteFile(room, f.id); changed = true; }
    if (room.text && room.textUpdated < cutoff) { room.text = ''; changed = true; }
    if (changed) broadcast(room);
    // room.bytes > 0 with no files means an upload is still running — keep the room until it finishes.
    // An empty private room stays open for a while after its last use, so its code still works.
    if (!room.files.size && !room.bytes && !room.text && !room.clients.size && !room.peers.size && !(room.code && room.touched > cutoff)) {
      rooms.delete(room.id);
      if (room.code) privateRooms--;
      fsp.rm(path.join(DATA_DIR, room.id), { recursive: true, force: true }).catch(() => {});
    }
  }
}

(async () => {
  // Shared items live in memory + temp folder; start clean on each boot.
  await fsp.rm(DATA_DIR, { recursive: true, force: true });
  await fsp.mkdir(DATA_DIR, { recursive: true });
  setInterval(cleanup, 5 * 60 * 1000).unref();
  server.listen(PORT, () => console.log(`ShareOnAir running on http://localhost:${PORT}`));
})();
