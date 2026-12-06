import { isIP } from 'node:net';

const login = 'mutation($input: LoginInput!) { login(input:$input) { accessToken refreshToken expiresIn } }';
const refresh = 'mutation($input: RefreshTokenInput!) { refreshToken(input:$input) { accessToken refreshToken expiresIn } }';
const logout = 'mutation($token: String!) { logout(refreshToken:$token) }';
const jwtPattern = /^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/;
const bodyLimit = 4096;

const graphqlStatus = {
  BAD_REQUEST: 400,
  UNAUTHORIZED: 401,
  FORBIDDEN: 403,
  RESOURCE_EXHAUSTED: 429,
  UNAVAILABLE: 503,
  TIMEOUT: 504,
};

class SessionError extends Error {
  constructor(code, status = graphqlStatus[code] || 502) {
    super(code);
    this.code = code;
    this.status = status;
  }
}

function respond(res, status, value) {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' }).end(JSON.stringify(value));
}

async function credentials(req) {
  const chunks = [];
  let length = 0;
  for await (const chunk of req.iterator({ destroyOnReturn: false })) {
    length += chunk.length;
    if (length > bodyLimit) {
      req.resume();
      throw new SessionError('BAD_REQUEST', 413);
    }
    chunks.push(chunk);
  }
  let data;
  try { data = JSON.parse(Buffer.concat(chunks).toString('utf8')); }
  catch { throw new SessionError('BAD_REQUEST'); }
  if (typeof data?.email !== 'string' || typeof data?.password !== 'string') {
    throw new SessionError('BAD_REQUEST');
  }
  return { email: data.email, password: data.password };
}

function claims(token) {
  if (!jwtPattern.test(token ?? '')) throw new SessionError('INTERNAL');
  try { return JSON.parse(Buffer.from(token.split('.')[1], 'base64url').toString('utf8')); }
  catch { throw new SessionError('INTERNAL'); }
}

export function createSessionHandler({ upstream, publicOrigin, port }) {
  if (publicOrigin) {
    const url = new URL(publicOrigin);
    if (url.protocol !== 'https:' || url.origin !== publicOrigin) {
      throw new Error('FRONTEND_ORIGIN must be an HTTPS origin without a trailing slash');
    }
  }
  const origins = new Set(publicOrigin ? [publicOrigin] : [
    new URL(`http://127.0.0.1:${port}`).origin,
    new URL(`http://localhost:${port}`).origin,
    new URL(`http://[::1]:${port}`).origin,
  ]);
  const cookieName = publicOrigin ? '__Secure-eventix-refresh' : 'eventix-refresh';
  const cookieAttributes = `Path=/session; HttpOnly; SameSite=Lax${publicOrigin ? '; Secure' : ''}`;

  function writeCookie(res, token, maxAge) {
    res.setHeader('Set-Cookie', `${cookieName}=${token}; Max-Age=${maxAge}; ${cookieAttributes}`);
  }

  function readCookie(req) {
    const key = cookieName + '=';
    const value = req.headers.cookie?.split(';').map(part => part.trim())
      .filter(part => part.startsWith(key));
    if (value?.length !== 1) return undefined;
    const token = value[0].slice(key.length);
    return jwtPattern.test(token) ? token : undefined;
  }

  async function gateway(req, query, variables, field) {
    const peer = req.socket.remoteAddress;
    const isLoopback = ['127.0.0.1', '::1', '::ffff:127.0.0.1'].includes(peer);
    const forwarded = req.headers['x-real-ip'];
    const ip = publicOrigin && isLoopback && isIP(forwarded || '') ? forwarded : peer;
    let response;
    try {
      response = await fetch(upstream, {
        method: 'POST',
        redirect: 'error',
        headers: { 'Content-Type': 'application/json', 'X-Real-IP': ip },
        signal: AbortSignal.timeout(10_000),
        body: JSON.stringify({ query, variables }),
      });
    } catch (error) {
      throw new SessionError(error.name === 'TimeoutError' ? 'TIMEOUT' : 'UNAVAILABLE');
    }
    if (response.status === 429) throw new SessionError('RESOURCE_EXHAUSTED');
    if (response.status === 401) throw new SessionError('UNAUTHORIZED');
    if (response.status >= 500) throw new SessionError('UNAVAILABLE');
    const result = await response.json().catch(() => null);
    if (result?.errors?.length) throw new SessionError(result.errors[0].extensions?.code || 'INTERNAL');
    if (!response.ok || !result?.data || !Object.hasOwn(result.data, field)) throw new SessionError('INTERNAL');
    return result.data[field];
  }

  function sendTokens(res, pair) {
    const userId = claims(pair?.accessToken)?.sub;
    const expiresAt = claims(pair?.refreshToken)?.exp;
    const maxAge = Math.floor(expiresAt - Date.now() / 1000);
    if (typeof userId !== 'string' || !userId || !Number.isSafeInteger(expiresAt) ||
        !Number.isSafeInteger(pair?.expiresIn) || pair.expiresIn <= 0 || maxAge <= 0) {
      throw new SessionError('INTERNAL');
    }
    writeCookie(res, pair.refreshToken, maxAge);
    respond(res, 200, { userId, accessToken: pair.accessToken, expiresIn: pair.expiresIn });
  }

  return async function handleSession(req, res, pathname) {
    const operation = pathname.slice('/session/'.length);
    res.setHeader('Cache-Control', 'no-store');
    if (!['login', 'refresh', 'logout'].includes(operation)) {
      respond(res, 404, { code: 'NOT_FOUND' });
      return;
    }
    if (req.method !== 'POST') {
      res.setHeader('Allow', 'POST');
      respond(res, 405, { code: 'BAD_REQUEST' });
      return;
    }
    if (!origins.has(req.headers.origin)) {
      respond(res, 403, { code: 'FORBIDDEN' });
      return;
    }
    if (!/^application\/json(?:;|$)/i.test(req.headers['content-type'] || '')) {
      respond(res, 415, { code: 'BAD_REQUEST' });
      return;
    }
    try {
      if (operation === 'login') {
        const input = await credentials(req);
        sendTokens(res, await gateway(req, login, { input }, 'login'));
        return;
      }
      const token = readCookie(req);
      if (operation === 'logout') {
        if (token) {
          try { await gateway(req, logout, { token }, 'logout'); }
          catch (error) { if (error.code !== 'UNAUTHORIZED') throw error; }
        }
        writeCookie(res, '', 0);
        res.writeHead(204).end();
        return;
      }
      if (!token) {
        res.writeHead(204).end();
        return;
      }
      sendTokens(res, await gateway(req, refresh, { input: { refreshToken: token } }, 'refreshToken'));
    } catch (error) {
      if (operation === 'refresh' && error.code === 'UNAUTHORIZED') writeCookie(res, '', 0);
      respond(res, error.status || 502, { code: error.code || 'INTERNAL' });
    }
  };
}
