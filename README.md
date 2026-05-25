# place

A real-time collaborative pixel canvas — 1000×1000 grid, one pixel at a time, shared across everyone connected.

## What it does

- 1000×1000 RGB canvas (3MB) held in memory in the primary process, persisted to `canvas.bin` every 30s
- Clustered Node.js workers handle WebSocket clients; primary coordinates pixel writes via IPC
- Region-based viewport culling (50×50 regions) so clients only get updates they care about
- Pre-gzipped canvas snapshots for fast initial sync
- Per-IP connection cap, idle timeout, and backpressure handling

## Stack

Plain Node.js — `node:cluster`, `node:http`, `ws`, `node:zlib`. No framework.

## Run it

```bash
npm install
npm start   # listens on port 3900
```

## Notes

- Listens on port `3900` (hardcoded in `server.js`).
- Canvas state persists to `canvas.bin` in the project root; gitignored.
- Uses up to 8 worker processes (`Math.min(cpus, 8)`).
