// Local OIDC/Entra-compatible fixture for the M5 live U2M governance gate.
// Issues RS256 JWTs and publishes JWKS/discovery metadata; no secrets/keys committed.
const crypto = require('crypto');
const http = require('http');

const port = Number(process.env.PORT || 8080);
const tenant = process.env.OIDC_TENANT || 'gate';
const issuer = process.env.OIDC_ISSUER || `http://oidc:${port}/${tenant}/v2.0`;
const audience = process.env.OIDC_AUDIENCE || 'unity-catalog-local';
const clientId = process.env.OIDC_CLIENT_ID || 'gate-client';

const { publicKey, privateKey } = crypto.generateKeyPairSync('rsa', {
  modulusLength: 2048,
});
const jwk = publicKey.export({ format: 'jwk' });
const jwks = { keys: [{ ...jwk, kid: 'gate-key', use: 'sig', alg: 'RS256' }] };

function b64url(value) {
  const buffer = Buffer.isBuffer(value) ? value : Buffer.from(value);
  return buffer.toString('base64').replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

function sign(payload) {
  const header = b64url(JSON.stringify({ alg: 'RS256', typ: 'JWT', kid: 'gate-key' }));
  const body = b64url(JSON.stringify(payload));
  const signer = crypto.createSign('RSA-SHA256');
  signer.update(`${header}.${body}`);
  return `${header}.${body}.${b64url(signer.sign(privateKey))}`;
}

function send(res, status, payload, contentType = 'application/json') {
  const body = typeof payload === 'string' ? payload : JSON.stringify(payload);
  res.writeHead(status, { 'Content-Type': contentType });
  res.end(body);
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  if (url.pathname === '/health') return send(res, 200, { status: 'ok' });
  if (url.pathname === '/jwks' || url.pathname.endsWith('/discovery/v2.0/keys')) {
    return send(res, 200, jwks);
  }
  if (url.pathname.endsWith('/.well-known/openid-configuration')) {
    return send(res, 200, {
      issuer,
      authorization_endpoint: `http://oidc:${port}/${tenant}/oauth2/v2.0/authorize`,
      token_endpoint: `http://oidc:${port}/${tenant}/oauth2/v2.0/token`,
      jwks_uri: `http://oidc:${port}/${tenant}/v2.0/discovery/v2.0/keys`,
      response_types_supported: ['code', 'id_token', 'token'],
      subject_types_supported: ['public'],
      id_token_signing_alg_values_supported: ['RS256'],
    });
  }
  if (url.pathname.endsWith('/oauth2/v2.0/token') && req.method === 'POST') {
    let body = '';
    req.on('data', (chunk) => { body += chunk; });
    req.on('end', () => {
      const params = new URLSearchParams(body);
      const role = params.get('role') || 'analyst_shipping';
      const email = params.get('username') || `${role}@example.com`;
      const now = Math.floor(Date.now() / 1000);
      const token = sign({
        iss: issuer,
        aud: audience,
        sub: email,
        email,
        roles: [role],
        iat: now,
        exp: now + 3600,
        azp: params.get('client_id') || clientId,
      });
      send(res, 200, { access_token: token, id_token: token, token_type: 'Bearer', expires_in: 3600 });
    });
    return;
  }
  if (url.pathname.endsWith('/oauth2/v2.0/authorize')) {
    const redirect = url.searchParams.get('redirect_uri') || 'http://localhost';
    const state = url.searchParams.get('state') || '';
    const target = `${redirect}?code=gate-code&state=${encodeURIComponent(state)}`;
    res.writeHead(302, { Location: target });
    return res.end();
  }
  send(res, 404, { error: 'not found' });
});
server.listen(port, '0.0.0.0', () => console.log(`OIDC fixture listening on ${port}`));
