// Platform Cube serving configuration (M4, FR-19 / AC-28).
//
// Cube executes the generated domain-prefixed models in /cube/conf/model and
// pushes every query down to the read-only Trino catalogs. The semantic layer
// keeps no cache and no pre-aggregations: force `cache: 'no-cache'` on every
// rewritten query (REST, GraphQL and the SQL API all pass through
// `queryRewrite`), and disable background cache renewal. Local auth is a
// placeholder API secret in docker-compose.yml; Entra ID token propagation
// Cube -> Trino -> Unity Catalog stays M5 (ADR 0009).
const u2mEnabled = process.env.CUBE_U2M_ENABLED === 'true';

const crypto = require('crypto');

let jwksCache = null;

async function loadJwks() {
  if (jwksCache) return jwksCache;
  const response = await fetch(process.env.CUBE_OIDC_JWKS_URI || 'http://oidc:8080/jwks');
  if (!response.ok) throw new Error('OIDC JWKS fetch failed');
  jwksCache = await response.json();
  return jwksCache;
}

function decodeSegment(segment) {
  return JSON.parse(Buffer.from(segment, 'base64url').toString('utf8'));
}

async function verifyToken(token) {
  const parts = token.split('.');
  if (parts.length !== 3) throw new Error('invalid U2M token');
  const header = decodeSegment(parts[0]);
  const payload = decodeSegment(parts[1]);
  const jwks = await loadJwks();
  const key = (jwks.keys || []).find((item) => item.kid === header.kid) || jwks.keys?.[0];
  if (!key) throw new Error('OIDC signing key not found');
  const publicKey = crypto.createPublicKey({ key, format: 'jwk' });
  const verifier = crypto.createVerify('RSA-SHA256');
  verifier.update(`${parts[0]}.${parts[1]}`);
  if (!verifier.verify(publicKey, Buffer.from(parts[2], 'base64url'))) {
    throw new Error('invalid U2M token signature');
  }
  const now = Math.floor(Date.now() / 1000);
  if (payload.exp && payload.exp < now) throw new Error('U2M token expired');
  const issuer = process.env.CUBE_OIDC_ISSUER || 'http://oidc:8080/gate/v2.0';
  if (payload.iss !== issuer) throw new Error('U2M token issuer mismatch');
  const audience = process.env.CUBE_OIDC_AUDIENCE || 'unity-catalog-local';
  const aud = Array.isArray(payload.aud) ? payload.aud : [payload.aud];
  if (!aud.includes(audience)) throw new Error('U2M token audience mismatch');
  return payload;
}

const u2mConfig = u2mEnabled
  ? {
      // U2M mode: each BI/user SQL connection must carry that user's OIDC token.
      checkSqlAuth: async (req, username, password) => {
        if (!password) {
          throw new Error('CUBE_U2M_ENABLED requires a per-user U2M token credential');
        }
        const claims = await verifyToken(password);
        const email = String(claims.email || claims.sub || username);
        return {
          username: email,
          securityContext: {
            sub: String(claims.sub || email),
            email,
            roles: Array.isArray(claims.roles) ? claims.roles : [],
            token: password,
          },
        };
      },
      contextToAppId: ({ securityContext }) => `u2m-${securityContext?.sub || 'anonymous'}`,
      driverFactory: ({ securityContext }) => {
        if (!securityContext?.token) {
          throw new Error('CUBE_U2M_ENABLED requires a per-user U2M token credential');
        }
        const { TrinoDriver } = require('@cubejs-backend/trino-driver');
        return new TrinoDriver({
          host: process.env.CUBEJS_DB_HOST || 'trino',
          port: Number(process.env.CUBEJS_DB_PORT || 8080),
          catalog: process.env.CUBEJS_DB_PRESTO_CATALOG || 'tpch',
          schema: process.env.CUBEJS_DB_NAME || 'tiny',
          user: securityContext.email,
          headers: { Authorization: `Bearer ${securityContext.token}` },
        });
      },
      extendContext: ({ securityContext }) => ({
        securityContext: { ...securityContext },
      }),
    }
  : {};

module.exports = {
  queryRewrite: (query) => ({ ...query, cache: 'no-cache' }),
  orchestratorOptions: {
    queryCacheOptions: { backgroundRenew: false },
  },
  ...u2mConfig,
};
