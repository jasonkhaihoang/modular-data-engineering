# Platform — Storage Spec — Verification Coverage

Normative verification coverage for [`../README.md`](../README.md).
Test cases carry the global `TC-N` IDs; non-test verification items record
smoke commands and state/artifact checks alongside tests.

## Test cases

| ID | Covers | Edge case / scenario | Expected | Test |
|----|--------|----------------------|----------|------|
| TC-87 | FR-11, AC-34 | URI-aware logical address resolution and local-path compatibility | `AddressLayout(domain, "s3a://lake").table_path("gold_x")` resolves to `s3a://lake/<domain>/gold/x`; local `Path` roots keep returning `Path`; `paths.lake_root_from_env()` passes URI roots through | `tests/unit/test_storage.py::test_layout_supports_local_and_s3_roots`, `tests/unit/test_paths.py::test_delta_path_validation_and_override` |
| TC-88 | FR-11, AC-34 | Dev storage config and secret hygiene | S3 config calculation reads endpoint/keys/region/path-style/STS from env; dev Compose uses pinned Silo with `lake` bucket bootstrap, env-driven root creds and S3 lake root; dev Trino templates use S3 vended credentials with no static keys; `.env.example` names only | `tests/unit/test_storage.py::test_s3_storage_config_from_env`, `test_dev_compose_uses_silo_storage`, `test_dev_serving_catalogs_use_s3_vending_without_static_keys`, `tests/unit/test_trino.py::test_trino_config_uses_uc_iceberg_rest`, `test_trino_config_has_no_static_s3_keys`, `tests/unit/test_governance_fixture.py::test_governance_compose_pins_silo_and_removes_rustfs` |
| TC-89 | FR-12, AC-35 | STS credential payload validation and secret-free env contract | Env-driven `sts_endpoint` + `role_arn` produces the UC `s3_compatible_access_key` payload; endpoint/ARN validation rejects bad values; missing required STS vars are explicit; no secret values are committed in the env contract | `tests/unit/test_storage.py::test_sts_credential_payload_and_validation`, `test_sts_env_contract_is_secret_free`, `tests/unit/test_m5_auth_policy.py::test_u2m_config_is_secret_free` |
| TC-90 | FR-11, AC-34 | Service-backed Silo lake writes, UC registration and Trino read | Spark writes probe tables to Silo under `s3://lake` locations and reads them by three-part name; Trino reads Silo-backed gold through UC Iceberg REST with vended credentials and matching counts/bounds | `tests/behavior/service/test_uc.py::test_uc_tables_registered_with_managed_locations`, `test_uc_spark_reads_three_part_name`, `tests/behavior/service/test_trino.py::test_trino_reads_via_uc_iceberg_rest`, `test_trino_count_matches_lake` |
| TC-91 | FR-12, AC-35 | Governance service gate STS vending and no static Trino keys | UC creates a `s3_compatible_access_key` credential with `sts_endpoint`/`role_arn`, temporary-path-credentials returns short-lived session credentials with expiry, and Trino serving config has vended credentials/no static keys | `tests/behavior/service/test_governance_service.py::test_silo_sts_uc_credential_vending` |
| TC-92 | FR-11, FR-10, AC-34 | Stable Silo DNS endpoint and env-rendered Trino endpoint across environments | dev uses `silo.localhost` with Compose `extra_hosts` host-gateway and no `SILO_HOST_IP` detection; one Trino catalog template renders `s3.endpoint` from `TRINO_S3_ENDPOINT` (production TLS hostname works without code changes) | `tests/unit/test_storage.py::test_trino_catalog_templates_render_endpoint_from_environment`, `test_dev_compose_uses_silo_storage`, `tests/unit/test_trino.py::test_trino_config_uses_uc_iceberg_rest` |
| TC-93 | FR-12, AC-35 | STS-only dev/qa/prod configuration | Compose and `scripts/configure_silo_uc.py` require `S3_STS_ENDPOINT` + `S3_STS_ROLE_ARN`; missing STS vars fail explicitly; static-key vending mode is absent; root/bootstrap creds remain env-driven | `tests/unit/test_storage.py::test_sts_credential_payload_and_validation`, `test_configure_silo_uc_rejects_missing_sts_env`, `test_dev_compose_uses_silo_storage` |

## Non-test verification

- Dev smoke: `scripts/start-platform.sh --seed` starts Silo/UC/Trino and runs
  `make demo-shipping` / `make demo-finance`; inspect UC table locations for
  `s3://lake/...` and verify `SELECT count(*) FROM shipping_dev.gold.port_performance`
  through Trino.
- Endpoint parity: `docker compose config` renders the same `silo.localhost`
  endpoint for host Spark and container clients; override `TRINO_S3_ENDPOINT`
  (and qa/prod S3 hostname/TLS vars) and re-render to prove no code change.
- Secret hygiene: `git grep` for committed S3 secret values outside the local
  Silo fixture env returns no production credentials; `.env.example` contains
  variable names only.
- Negative check: serving catalogs (`trino/catalog/*.properties`) contain no
  access-key/secret-key entries and carry the `${TRINO_S3_ENDPOINT}` template
  placeholder.
- Production STS live verification (AC-35): record the production UC credential
  (`sts_endpoint` + `role_arn`), `temporary-path-credentials` session-token
  response and Trino S3-backed read under `docs/verification/m5/README.md` once
  the operator supplies the production role/endpoint/secrets. Pending until then.
