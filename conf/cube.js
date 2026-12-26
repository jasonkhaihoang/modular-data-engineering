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

const u2mConfig = u2mEnabled
  ? {
      // U2M mode requires the platform BI token adapters to pass each user's
      // Entra token as SQL credentials/security context; never fall back to a
      // shared elevated principal for user queries.
      checkSqlAuth: async (req, username, password) => {
        if (!password) {
          throw new Error('CUBE_U2M_ENABLED requires a per-user U2M token credential');
        }
        return {
          username,
          securityContext: { sub: username, roles: [] },
        };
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
