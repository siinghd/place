const cluster = require('node:cluster');
const os = require('node:os');
const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const { WebSocketServer } = require('ws');
const zlib = require('node:zlib');

// --- Config ---
const PORT = 3900;
const CW = 1000, CH = 1000;
const CANVAS_BYTES = CW * CH * 3;
const CANVAS_FILE = path.join(__dirname, 'canvas.bin');
const SAVE_MS = 30000;
const BCAST_MS = 50;
const WORKERS = Math.min(os.cpus().length, 8);
const MAX_PENDING = 80000;
const MAX_PX_PER_MSG = 2000;
const MAX_CONNS_PER_IP = 8;
const BACKPRESSURE_LIMIT = 1 << 17; // 128KB
const IDLE_TIMEOUT_MS = 5 * 60 * 1000; // 5 min — disconnect idle clients

// Region-based viewport culling
const REGION_SIZE = 50; // 50x50 pixel regions
const REGIONS_X = Math.ceil(CW / REGION_SIZE);  // 20
const REGIONS_Y = Math.ceil(CH / REGION_SIZE);  // 20
const TOTAL_REGIONS = REGIONS_X * REGIONS_Y;     // 400

const MIME = { '.html': 'text/html', '.js': 'application/javascript', '.css': 'text/css', '.png': 'image/png', '.ico': 'image/x-icon' };

// ========================================
// PRIMARY — canvas state + IPC coordinator
// ========================================
if (cluster.isPrimary) {
  cluster.setupPrimary({ serialization: 'advanced' });

  const canvas = Buffer.alloc(CANVAS_BYTES, 255);
  if (fs.existsSync(CANVAS_FILE)) {
    try {
      const d = fs.readFileSync(CANVAS_FILE);
      if (d.length === CANVAS_BYTES) d.copy(canvas);
      console.log('[primary] Canvas loaded');
    } catch (e) { console.error('[primary] Load failed:', e.message); }
  }

  setInterval(() => {
    fs.writeFile(CANVAS_FILE, canvas, (err) => {
      if (err) console.error('[primary] Save failed:', err.message);
    });
  }, SAVE_MS);

  // Pre-compressed canvas cache
  let compressedCanvas = null;
  let compressDirty = true;
  let compressing = false;

  function refreshCompressed() {
    if (compressing) return;
    compressing = true;
    zlib.gzip(canvas, { level: 6 }, (err, result) => {
      compressing = false;
      if (!err) { compressedCanvas = result; compressDirty = false; }
    });
  }
  refreshCompressed();
  setInterval(() => { if (compressDirty) refreshCompressed(); }, 2000);

  let totalConns = 0;
  const workers = new Map();

  function spawnWorker() {
    const w = cluster.fork();
    workers.set(w.id, w);

    w.on('message', (msg) => {
      switch (msg.t) {
        case 'px': {
          const d = msg.d;
          const count = Math.floor(d.length / 7);
          for (let i = 0; i < count; i++) {
            const off = i * 7;
            const x = (d[off] << 8) | d[off + 1];
            const y = (d[off + 2] << 8) | d[off + 3];
            if (x < CW && y < CH) {
              const idx = (y * CW + x) * 3;
              canvas[idx] = d[off + 4];
              canvas[idx + 1] = d[off + 5];
              canvas[idx + 2] = d[off + 6];
            }
          }
          compressDirty = true;
          for (const [id, ow] of workers) {
            if (id !== w.id && !ow.isDead()) {
              try { ow.send(msg); } catch (e) {}
            }
          }
          break;
        }
        case 'gc': {
          if (compressedCanvas) {
            try { w.send({ t: 'cs', d: compressedCanvas, rid: msg.rid }); } catch (e) {}
          } else {
            zlib.gzip(canvas, { level: 6 }, (err, result) => {
              if (!err && !w.isDead()) {
                compressedCanvas = result; compressDirty = false;
                try { w.send({ t: 'cs', d: result, rid: msg.rid }); } catch (e) {}
              }
            });
          }
          break;
        }
        case 'cc': {
          totalConns += msg.d;
          const countMsg = { t: 'uc', d: totalConns };
          for (const [, ow] of workers) {
            if (!ow.isDead()) try { ow.send(countMsg); } catch (e) {}
          }
          break;
        }
      }
    });
  }

  for (let i = 0; i < WORKERS; i++) spawnWorker();

  cluster.on('exit', (dead) => {
    console.log(`[primary] Worker ${dead.id} died, respawning`);
    workers.delete(dead.id);
    spawnWorker();
  });

  function saveAndExit() {
    fs.writeFileSync(CANVAS_FILE, canvas);
    console.log('[primary] Canvas saved');
    process.exit(0);
  }
  process.on('SIGTERM', saveAndExit);
  process.on('SIGINT', saveAndExit);

  console.log(`[primary] place.hsingh.app — ${WORKERS} workers, ${TOTAL_REGIONS} regions (${REGION_SIZE}px)`);

// ========================================
// WORKER — HTTP + WebSocket + viewport culling
// ========================================
} else {

  const localCanvas = Buffer.alloc(CANVAS_BYTES, 255);
  let userCount = 0;

  // --- Pre-allocated pending pixel buffer ---
  const pendingBuf = Buffer.allocUnsafe(MAX_PENDING * 7);
  let pendingLen = 0;

  function addPending(x, y, r, g, b) {
    if (pendingLen >= MAX_PENDING) return;
    const off = pendingLen * 7;
    pendingBuf.writeUInt16BE(x, off);
    pendingBuf.writeUInt16BE(y, off + 2);
    pendingBuf[off + 4] = r;
    pendingBuf[off + 5] = g;
    pendingBuf[off + 6] = b;
    pendingLen++;
  }

  function applyPixel(x, y, r, g, b) {
    if (x >= CW || y >= CH) return;
    const idx = (y * CW + x) * 3;
    localCanvas[idx] = r;
    localCanvas[idx + 1] = g;
    localCanvas[idx + 2] = b;
    addPending(x, y, r, g, b);
  }

  // --- IPC ---
  const canvasCallbacks = new Map();
  let ridCounter = 0;

  process.on('message', (msg) => {
    switch (msg.t) {
      case 'px': {
        const d = msg.d;
        const count = Math.floor(d.length / 7);
        for (let i = 0; i < count; i++) {
          const off = i * 7;
          const x = (d[off] << 8) | d[off + 1];
          const y = (d[off + 2] << 8) | d[off + 3];
          applyPixel(x, y, d[off + 4], d[off + 5], d[off + 6]);
        }
        break;
      }
      case 'cs': {
        const cb = canvasCallbacks.get(msg.rid);
        if (cb) { canvasCallbacks.delete(msg.rid); cb(msg.d); }
        break;
      }
      case 'uc': {
        userCount = msg.d;
        broadcastUserCount();
        break;
      }
    }
  });

  function requestCanvas(cb) {
    const rid = ridCounter++;
    canvasCallbacks.set(rid, cb);
    process.send({ t: 'gc', rid });
  }

  // --- IP tracking ---
  const ipConns = new Map();

  // --- HTTP ---
  const server = http.createServer((req, res) => {
    let fp = req.url === '/' ? '/index.html' : req.url.split('?')[0];
    fp = path.join(__dirname, 'public', fp);
    const ext = path.extname(fp);
    const mime = MIME[ext] || 'application/octet-stream';
    fs.readFile(fp, (err, data) => {
      if (err) { res.writeHead(404); res.end('Not found'); return; }
      res.writeHead(200, {
        'Content-Type': mime,
        'Cache-Control': ext === '.html' ? 'no-cache' : 'public, max-age=3600',
      });
      res.end(data);
    });
  });

  // --- WebSocket ---
  const wss = new WebSocketServer({
    server,
    maxPayload: 1 << 16,
    skipUTF8Validation: true,
    perMessageDeflate: false,
  });

  function broadcastUserCount() {
    const buf = Buffer.allocUnsafe(5);
    buf[0] = 3;
    buf.writeUInt32BE(userCount, 1);
    for (const c of wss.clients) {
      if (c.readyState === 1 && c.bufferedAmount < BACKPRESSURE_LIMIT) c.send(buf);
    }
  }

  // --- Region helpers ---
  function pixelToRegion(x, y) {
    return Math.floor(y / REGION_SIZE) * REGIONS_X + Math.floor(x / REGION_SIZE);
  }

  function computeRegions(vx, vy, vw, vh) {
    // Returns Set of region indices visible in this viewport
    const regions = new Set();
    const rx0 = Math.max(0, Math.floor(vx / REGION_SIZE));
    const ry0 = Math.max(0, Math.floor(vy / REGION_SIZE));
    const rx1 = Math.min(REGIONS_X - 1, Math.floor((vx + vw) / REGION_SIZE));
    const ry1 = Math.min(REGIONS_Y - 1, Math.floor((vy + vh) / REGION_SIZE));
    for (let ry = ry0; ry <= ry1; ry++) {
      for (let rx = rx0; rx <= rx1; rx++) {
        regions.add(ry * REGIONS_X + rx);
      }
    }
    return regions;
  }

  // --- Broadcast loop with viewport culling + deduplication ---
  setInterval(() => {
    if (pendingLen === 0) return;

    // 1. Group pixels by region, dedup by position (last write wins)
    //    regionMap: regionIdx -> Map(posKey, pendingBufOffset)
    const regionMap = new Map();

    for (let i = 0; i < pendingLen; i++) {
      const off = i * 7;
      const x = pendingBuf.readUInt16BE(off);
      const y = pendingBuf.readUInt16BE(off + 2);
      const ri = pixelToRegion(x, y);
      const posKey = y * CW + x; // unique per pixel position

      let rmap = regionMap.get(ri);
      if (!rmap) { rmap = new Map(); regionMap.set(ri, rmap); }
      rmap.set(posKey, off); // last write wins — deduplication
    }

    pendingLen = 0;

    // 2. Count total unique pixels and build "all pixels" buffer (for full-viewport clients)
    let totalUnique = 0;
    for (const rmap of regionMap.values()) totalUnique += rmap.size;
    if (totalUnique === 0) return;

    const allBuf = Buffer.allocUnsafe(3 + totalUnique * 7);
    allBuf[0] = 2;
    allBuf.writeUInt16BE(Math.min(totalUnique, 0xFFFF), 1);
    let allOff = 3;
    for (const rmap of regionMap.values()) {
      for (const srcOff of rmap.values()) {
        pendingBuf.copy(allBuf, allOff, srcOff, srcOff + 7);
        allOff += 7;
      }
    }

    // 3. Build per-region buffers (lazily, only when needed)
    const regionBufs = new Map();
    function getRegionBuf(ri) {
      let buf = regionBufs.get(ri);
      if (buf) return buf;
      const rmap = regionMap.get(ri);
      if (!rmap) return null;
      const count = rmap.size;
      buf = Buffer.allocUnsafe(3 + count * 7);
      buf[0] = 2;
      buf.writeUInt16BE(count, 1);
      let off = 3;
      for (const srcOff of rmap.values()) {
        pendingBuf.copy(buf, off, srcOff, srcOff + 7);
        off += 7;
      }
      regionBufs.set(ri, buf);
      return buf;
    }

    // 4. Send to each client based on their viewport
    for (const c of wss.clients) {
      if (c.readyState !== 1 || c.bufferedAmount > BACKPRESSURE_LIMIT) continue;

      const regions = c._regions;

      // No viewport set or viewing >80% of canvas → send all
      if (!regions || regions.size >= TOTAL_REGIONS * 0.8) {
        c.send(allBuf);
        continue;
      }

      // Collect matching pixels for this client's viewport
      let clientPixels = 0;
      const matchingRegions = [];
      for (const ri of regions) {
        const rmap = regionMap.get(ri);
        if (rmap) {
          matchingRegions.push(ri);
          clientPixels += rmap.size;
        }
      }
      if (clientPixels === 0) continue;

      // If they see all updated regions anyway, send shared buffer
      if (matchingRegions.length === regionMap.size) {
        c.send(allBuf);
        continue;
      }

      // Build filtered buffer — only pixels in their viewport
      if (matchingRegions.length === 1) {
        // Single region — use cached region buffer
        c.send(getRegionBuf(matchingRegions[0]));
      } else {
        // Multiple regions — combine into one message
        const buf = Buffer.allocUnsafe(3 + clientPixels * 7);
        buf[0] = 2;
        buf.writeUInt16BE(clientPixels, 1);
        let off = 3;
        for (const ri of matchingRegions) {
          for (const srcOff of regionMap.get(ri).values()) {
            pendingBuf.copy(buf, off, srcOff, srcOff + 7);
            off += 7;
          }
        }
        c.send(buf);
      }
    }
  }, BCAST_MS);

  // --- Idle timeout sweep ---
  setInterval(() => {
    const now = Date.now();
    for (const c of wss.clients) {
      if (c.readyState === 1 && c._lastActive && (now - c._lastActive) > IDLE_TIMEOUT_MS) {
        c.close(1000, 'Idle timeout');
      }
    }
  }, 60000);

  // --- Connection handler ---
  wss.on('connection', (ws, req) => {
    const ip = req.headers['x-forwarded-for']?.split(',')[0]?.trim() || req.socket.remoteAddress;

    const count = (ipConns.get(ip) || 0) + 1;
    if (count > MAX_CONNS_PER_IP) {
      ws.close(1008, 'Too many connections');
      return;
    }
    ipConns.set(ip, count);

    ws._regions = null; // null = full canvas (no viewport set yet)
    ws._lastActive = Date.now();

    process.send({ t: 'cc', d: 1 });

    // Send compressed canvas from primary
    requestCanvas((compressed) => {
      if (ws.readyState !== 1) return;
      const buf = Buffer.allocUnsafe(5 + compressed.length);
      buf[0] = 1;
      buf.writeUInt32BE(compressed.length, 1);
      compressed.copy(buf, 5);
      ws.send(buf);
    });

    ws.on('message', (data) => {
      if (!(data instanceof Buffer)) return;
      ws._lastActive = Date.now();

      if (data.length === 7) {
        // Single pixel
        const x = data.readUInt16BE(0);
        const y = data.readUInt16BE(2);
        if (x < CW && y < CH) {
          applyPixel(x, y, data[4], data[5], data[6]);
          process.send({ t: 'px', d: Buffer.from(data) });
        }

      } else if (data.length >= 3 && data[0] === 5) {
        // Batch draw
        const count = Math.min(data.readUInt16BE(1), MAX_PX_PER_MSG);
        const expected = 3 + count * 7;
        if (data.length < expected) return;

        for (let i = 0; i < count; i++) {
          const off = 3 + i * 7;
          const x = data.readUInt16BE(off);
          const y = data.readUInt16BE(off + 2);
          if (x < CW && y < CH) {
            applyPixel(x, y, data[off + 4], data[off + 5], data[off + 6]);
          }
        }
        const pxBuf = Buffer.allocUnsafe(count * 7);
        data.copy(pxBuf, 0, 3, 3 + count * 7);
        process.send({ t: 'px', d: pxBuf });

      } else if (data.length === 9 && data[0] === 6) {
        // Viewport update: type(1) + x(2) + y(2) + w(2) + h(2)
        const vx = data.readUInt16BE(1);
        const vy = data.readUInt16BE(3);
        const vw = data.readUInt16BE(5);
        const vh = data.readUInt16BE(7);

        if (vw >= CW && vh >= CH) {
          ws._regions = null; // full canvas
        } else {
          ws._regions = computeRegions(vx, vy, vw, vh);
        }
      }
    });

    ws.on('close', () => {
      const c = (ipConns.get(ip) || 1) - 1;
      if (c <= 0) ipConns.delete(ip); else ipConns.set(ip, c);
      process.send({ t: 'cc', d: -1 });
    });

    ws.on('error', () => {});
  });

  server.listen(PORT, () => {
    console.log(`[worker ${process.pid}] Ready`);
  });
}
