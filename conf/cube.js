// Platform Cube serving configuration (M4, FR-19 / AC-28).
//
// Cube executes the generated domain-prefixed models in /cube/conf/model and
// pushes every query down to the read-only Trino catalogs. The semantic layer
// keeps no cache and no pre-aggregations: force `cache: 'no-cache'` on every
// rewritten query (REST, GraphQL and the SQL API all pass through
// `queryRewrite`), and disable background cache renewal. Local auth is a
// placeholder API secret in docker-compose.yml; Entra ID token propagation
// Cube -> Trino -> Unity Catalog stays M5 (ADR 0009).
module.exports = {
  queryRewrite: (query) => ({ ...query, cache: 'no-cache' }),
  orchestratorOptions: {
    queryCacheOptions: { backgroundRenew: false },
  },
};
