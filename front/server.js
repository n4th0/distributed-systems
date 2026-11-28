'use strict';
/**
 * Front de WaterManagement (Node.js, sin dependencias externas).
 *
 *  - Sirve el dashboard estático (public/index.html) públicamente.
 *  - Reenvía /api/v1/* a API_Central (HTTPS, certificado autofirmado verificado con WM_CA_CERT):
 *      · GET sin clave del navegador  -> el Front añade la clave de SOLO LECTURA (API_READ_KEY).
 *        Así la clave de lectura nunca llega al navegador y el panel es público pero de solo lectura.
 *      · Cualquier otra petición (órdenes) o GET de auditoría -> exige que el navegador aporte la clave
 *        de administrador en X-API-Key (el usuario la teclea en el panel; se guarda en sessionStorage).
 *  - Registra IP del navegador en X-Forwarded-For para que CENTRAL la audite.
 */
const http = require('http');
const https = require('https');
const fs = require('fs');
const path = require('path');

const PORT = parseInt(process.env.PORT || '3000', 10);
const API = new URL(process.env.API_CENTRAL_URL || 'https://central:8443');
const READ_KEY = process.env.API_READ_KEY || '';
const VERIFY = (process.env.WM_TLS_VERIFY || 'true').toLowerCase() !== 'false';
const CA = process.env.WM_CA_CERT && fs.existsSync(process.env.WM_CA_CERT) ? fs.readFileSync(process.env.WM_CA_CERT) : undefined;
const PUBLIC_DIR = path.join(__dirname, 'public');

const agent = API.protocol === 'https:'
  ? new https.Agent({ ca: CA, rejectUnauthorized: VERIFY, servername: process.env.API_TLS_SERVERNAME || API.hostname, keepAlive: true })
  : new http.Agent({ keepAlive: true });
const transport = API.protocol === 'https:' ? https : http;

const SEC_HEADERS = {
  'X-Content-Type-Options': 'nosniff',
  'X-Frame-Options': 'DENY',
  'Referrer-Policy': 'no-referrer',
  'Content-Security-Policy': "default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'; connect-src 'self'; img-src 'self' data:",
};
const STATIC = { '/': 'index.html', '/index.html': 'index.html' };
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css' };

function send(res, code, body, headers = {}) {
  res.writeHead(code, { ...SEC_HEADERS, ...headers });
  res.end(body);
}

function proxy(req, res) {
  const clientKey = req.headers['x-api-key'];
  const key = clientKey || (req.method === 'GET' ? READ_KEY : '');
  const headers = {
    'x-api-key': key,
    'content-type': req.headers['content-type'] || 'application/json',
    'x-forwarded-for': ((req.headers['x-forwarded-for'] ? req.headers['x-forwarded-for'] + ', ' : '') + req.socket.remoteAddress).replace('::ffff:', ''),
  };
  if (req.headers['content-length']) headers['content-length'] = req.headers['content-length'];
  const up = transport.request({
    protocol: API.protocol, hostname: API.hostname, port: API.port || (API.protocol === 'https:' ? 443 : 80),
    method: req.method, path: req.url, headers, agent, timeout: 8000,
  }, (r) => {
    res.writeHead(r.statusCode, { ...SEC_HEADERS, 'content-type': r.headers['content-type'] || 'application/json', 'cache-control': 'no-store' });
    r.pipe(res);
  });
  up.on('timeout', () => up.destroy(new Error('timeout')));
  up.on('error', (e) => send(res, 502, JSON.stringify({ ok: false, error: 'API_Central no disponible: ' + e.message }), { 'content-type': 'application/json' }));
  req.pipe(up);
}

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/healthz') return send(res, 200, 'ok', { 'content-type': 'text/plain' });
  if (url.startsWith('/api/v1/')) return proxy(req, res);
  if (req.method !== 'GET' && req.method !== 'HEAD') return send(res, 405, 'method not allowed');
  const file = STATIC[url];
  if (!file) return send(res, 404, 'not found');
  fs.readFile(path.join(PUBLIC_DIR, file), (err, data) => {
    if (err) return send(res, 500, 'error');
    send(res, 200, data, { 'content-type': MIME[path.extname(file)] || 'application/octet-stream', 'cache-control': 'no-cache' });
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`[front] http://0.0.0.0:${PORT} -> API_Central ${API.origin} (verificación TLS: ${VERIFY}, CA: ${CA ? 'sí' : 'no'}, clave de lectura: ${READ_KEY ? 'sí' : 'NO'})`);
});
