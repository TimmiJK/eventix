import { createServer } from 'node:http';
import { createReadStream, statSync } from 'node:fs';
import { request as httpRequest } from 'node:http';
import { request as httpsRequest } from 'node:https';
import { extname, join, relative, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createSessionHandler } from './session.mjs';

const publicDir = fileURLToPath(new URL('./public', import.meta.url));
const upstream = new URL(process.env.GATEWAY_URL || 'http://127.0.0.1:8080/query');
const port = Number(process.env.FRONTEND_PORT || 3000);
const host = process.env.FRONTEND_HOST || '127.0.0.1';
const handleSession = createSessionHandler({ upstream, publicOrigin: process.env.FRONTEND_ORIGIN, port });
const types = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.jpg': 'image/jpeg',
  '.svg': 'image/svg+xml',
  '.webp': 'image/webp',
  '.woff2': 'font/woff2',
};

function proxy(req, res) {
  if (req.method !== 'POST') {
    res.writeHead(405, { Allow: 'POST' }).end();
    return;
  }
  if (!/^application\/json(?:;|$)/i.test(req.headers['content-type'] || '')) {
    res.writeHead(415).end();
    return;
  }
  const headers = {
    'Content-Type': 'application/json',
    'X-Real-IP': req.socket.remoteAddress,
  };
  if (req.headers.authorization) headers.Authorization = req.headers.authorization;
  const send = upstream.protocol === 'https:' ? httpsRequest : httpRequest;
  const forward = send(upstream, { method: 'POST', headers, timeout: 10_000 }, response => {
    res.writeHead(response.statusCode, {
      'Content-Type': response.headers['content-type'] || 'application/json',
      'Cache-Control': 'no-store',
    });
    response.on('error', () => res.destroy());
    response.pipe(res);
  });
  forward.on('timeout', () => forward.destroy(new Error('Gateway timeout')));
  forward.on('error', () => {
    if (res.headersSent) res.destroy();
    else res.writeHead(502, { 'Content-Type': 'application/json' }).end('{"errors":[{"extensions":{"code":"UNAVAILABLE"}}]}');
  });
  res.on('close', () => { if (!res.writableEnded) forward.destroy(); });
  let bytes = 0;
  req.on('data', chunk => {
    bytes += chunk.length;
    if (bytes <= 64 * 1024) return;
    req.unpipe(forward);
    if (!res.headersSent) res.writeHead(413).end();
    forward.destroy();
  });
  req.pipe(forward);
}

function serve(req, res, pathname) {
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    res.writeHead(405, { Allow: 'GET, HEAD' }).end();
    return;
  }
  const file = join(publicDir, decodeURIComponent(pathname === '/' ? '/index.html' : pathname));
  const location = relative(publicDir, file);
  if (location === '..' || location.startsWith('..' + sep) || !types[extname(file)]) {
    res.writeHead(404).end();
    return;
  }
  let stat;
  try { stat = statSync(file); } catch { res.writeHead(404).end(); return; }
  if (!stat.isFile()) { res.writeHead(404).end(); return; }
  res.writeHead(200, {
    'Content-Type': types[extname(file)],
    'Content-Length': stat.size,
    'Cache-Control': 'no-cache',
  });
  if (req.method === 'HEAD') res.end();
  else {
    const stream = createReadStream(file);
    stream.on('error', () => res.destroy());
    stream.pipe(res);
  }
}

createServer({ requestTimeout: 15_000, headersTimeout: 10_000 }, async (req, res) => {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('Referrer-Policy', 'same-origin');
  res.setHeader('Content-Security-Policy', "default-src 'self'; style-src 'self'; img-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'");
  try {
    const { pathname } = new URL(req.url, 'http://localhost');
    if (pathname.startsWith('/session/')) await handleSession(req, res, pathname);
    else if (pathname === '/query') proxy(req, res);
    else serve(req, res, pathname);
  } catch {
    if (!res.headersSent) res.writeHead(400).end();
    else res.destroy();
  }
}).listen(port, host, () => console.log(`Eventix: http://${host}:${port}`));
