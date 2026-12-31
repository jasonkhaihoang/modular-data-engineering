.PHONY: run-shipping run-finance demo-shipping demo-finance static-check test test-container test-service test-live install install-hooks worktree-setup platform-up platform-down clean trino-register trino-register-finance silo-uc-setup thriftserver dbt-silver dbt-gold dbt-build dbt-test streaming-up streaming-down streaming-jobs-up streaming-jobs-down stream-restart stream-status cdc-setup streaming-bronze streaming-rt test-streaming semantic-generate semantic-models semantic-up semantic-down semantic-test semantic-service-test bi-grafana-dashboards bi-governed-render bi-governed-provision bi-prototype-up bi-prototype-provision bi-prototype-status bi-prototype-down bi-prototype-cleanup test-bi-prototype

platform-up:
	scripts/start-platform.sh

platform-down:
	docker compose down

PY ?= $(CURDIR)/.venv/bin/python
RUFF ?= $(CURDIR)/.venv/bin/ruff
export PYTHONPATH := $(CURDIR)/src$(if $(PYTHONPATH),:$(PYTHONPATH))
DOMAIN ?= shipping
ENV ?= dev
ENTITY ?= container_events
PRODUCT ?= gold_port_performance_rt
UNITY_CATALOG_URL ?= http://localhost:8082
TRINO_URL ?= http://localhost:8081
THRIFT_BIND_HOST ?= localhost
KAFKA_BOOTSTRAP ?= localhost:9092
SCHEMA_REGISTRY_URL ?= http://localhost:8088/apis/ccompat/v7
CONNECT_URL ?= http://localhost:8083
UC_ICEBERG_REST_URI ?= http://localhost:8082/api/2.1/unity-catalog/iceberg
LAKE_ROOT ?= data/lake
DEV_LAKE_ROOT ?= s3a://lake
SILO_HOST_IP ?= $(shell (ipconfig getifaddr en0 2>/dev/null || ipconfig getifaddr en1 2>/dev/null || hostname -I 2>/dev/null | awk '{print $$1}') | head -1)
ifeq ($(SILO_HOST_IP),)
SILO_HOST_IP := localhost
endif
S3_ENDPOINT_URL ?= http://localhost:9000
S3_UC_ENDPOINT_URL ?= http://$(SILO_HOST_IP):9000
S3_ACCESS_KEY_ID ?= siloadmin
S3_SECRET_ACCESS_KEY ?= siloadmin
S3_REGION ?= us-east-1
S3_PATH_STYLE_ACCESS ?= true
S3_STS_ENDPOINT ?= http://minio:9000
S3_STS_ROLE_ARN ?= arn:aws:iam:::role/uc-tables
DEV_S3_CLIENT_ENV = S3_ENDPOINT_URL=$(S3_ENDPOINT_URL) S3_UC_ENDPOINT_URL=$(S3_UC_ENDPOINT_URL) S3_ACCESS_KEY_ID=$(S3_ACCESS_KEY_ID) S3_SECRET_ACCESS_KEY=$(S3_SECRET_ACCESS_KEY) S3_REGION=$(S3_REGION) S3_PATH_STYLE_ACCESS=$(S3_PATH_STYLE_ACCESS) S3_STS_ENDPOINT=$(S3_STS_ENDPOINT) S3_STS_ROLE_ARN=$(S3_STS_ROLE_ARN)
DEV_S3_ENV = LAKE_ROOT=$(DEV_LAKE_ROOT) $(DEV_S3_CLIENT_ENV)

install:
	pip install -e ".[dev]"

test:
	$(PY) -m pytest tests/ -q

static-check:
	$(PY) scripts/static_check.py
	$(RUFF) check src scripts tests

test-container:
	docker build -f Dockerfile.test -t mde-test:local .
	docker run --rm mde-test:local

install-hooks:
	ln -sf ../../scripts/pre-commit.sh .git/hooks/pre-commit

worktree-setup:
	scripts/worktree-setup.sh

test-service:
	$(DEV_S3_ENV) $(PY) -m pytest tests/behavior/service -m service -q

test-live:
	$(PY) -m pytest -m live -q

run-shipping:
	$(DEV_S3_ENV) DOMAIN=$(DOMAIN) ENV=$(ENV) UNITY_CATALOG_URL=$(UNITY_CATALOG_URL) $(PY) -m shipping.pipeline --env $(ENV)

run-finance:
	$(DEV_S3_ENV) DOMAIN=finance ENV=$(ENV) UNITY_CATALOG_URL=$(UNITY_CATALOG_URL) $(PY) -m finance.pipeline --env $(ENV)

demo-shipping:
	$(DEV_S3_ENV) DOMAIN=$(DOMAIN) ENV=$(ENV) UNITY_CATALOG_URL=$(UNITY_CATALOG_URL) $(PY) -m shipping.pipeline --demo --scale tiny --env $(ENV)

demo-finance:
	$(DEV_S3_ENV) DOMAIN=finance ENV=$(ENV) UNITY_CATALOG_URL=$(UNITY_CATALOG_URL) $(PY) -m finance.pipeline --demo --scale tiny --env $(ENV)

thriftserver:
	$(DEV_S3_ENV) PYTHON_BIN=$(PY) THRIFT_BIND_HOST=$(THRIFT_BIND_HOST) scripts/start_thriftserver.sh

dbt-silver:
	$(DEV_S3_ENV) UNITY_CATALOG_URL=$(UNITY_CATALOG_URL) $(PY) -m data_platform.batch run --layer silver --project $(DOMAIN)

dbt-gold:
	$(DEV_S3_ENV) UNITY_CATALOG_URL=$(UNITY_CATALOG_URL) $(PY) -m data_platform.batch run --layer gold --project $(DOMAIN)

dbt-build:
	$(DEV_S3_ENV) UNITY_CATALOG_URL=$(UNITY_CATALOG_URL) $(PY) -m data_platform.batch build --select "tag:silver tag:gold" --project $(DOMAIN)

dbt-test:
	$(DEV_S3_ENV) UNITY_CATALOG_URL=$(UNITY_CATALOG_URL) $(PY) -m data_platform.batch test --project $(DOMAIN)

silo-uc-setup:
	$(DEV_S3_ENV) $(PY) scripts/configure_silo_uc.py --catalog-url $(UNITY_CATALOG_URL) --lake-root $(DEV_LAKE_ROOT)

trino-register:
	$(DEV_S3_ENV) DOMAIN=$(DOMAIN) ENV=$(ENV) UNITY_CATALOG_URL=$(UNITY_CATALOG_URL) TRINO_URL=$(TRINO_URL) \
		$(PY) -m data_platform.io.trino

trino-register-finance:
	$(DEV_S3_ENV) DOMAIN=finance ENV=$(ENV) UNITY_CATALOG_URL=$(UNITY_CATALOG_URL) TRINO_URL=$(TRINO_URL) \
		$(PY) -m data_platform.io.trino --domain finance \
		--tables lc_exposure,portfolio_summary,document_discrepancies_and_causes

# --- CDC + streaming (M3) ----------------------------------------------------
streaming-up:
	scripts/worktree-compose.sh --profile streaming up -d kafka apicurio debezium oltp-shipping oltp-finance

streaming-down:
	scripts/worktree-compose.sh --profile streaming stop kafka apicurio debezium oltp-shipping oltp-finance

streaming-jobs-up:
	scripts/worktree-compose.sh --profile streaming up -d shipping_stream_ingest finance_stream_ingest shipping_stream_transform finance_stream_transform

streaming-jobs-down:
	scripts/worktree-compose.sh --profile streaming stop shipping_stream_ingest finance_stream_ingest shipping_stream_transform finance_stream_transform

MODE ?= ingest
stream-restart:
	scripts/worktree-compose.sh --profile streaming restart $(DOMAIN)_stream_$(MODE)

stream-status:
	$(PY) -m data_platform.streaming.cli --help >/dev/null
	find data/ops/streaming -maxdepth 1 -name '*.json' -print -exec cat {} \; 2>/dev/null || true

cdc-setup:
	PYTHONPATH=src $(PY) -m data_platform.cdc.setup --domain $(DOMAIN) \
		--bootstrap $(KAFKA_BOOTSTRAP) --registry-url $(SCHEMA_REGISTRY_URL) \
		--connect-url $(CONNECT_URL)

streaming-bronze:
	PYTHONPATH=src $(PY) -m data_platform.streaming.cli bronze \
		--domain $(DOMAIN) --entity $(ENTITY) --lake-root $(LAKE_ROOT) \
		--bootstrap $(KAFKA_BOOTSTRAP) --available-now

streaming-rt:
	PYTHONPATH=src UC_ICEBERG_REST_URI=$(UC_ICEBERG_REST_URI) $(DEV_S3_CLIENT_ENV) \
		$(PY) -m data_platform.streaming.cli rt --domain $(DOMAIN) \
		--product $(PRODUCT) --warehouse $(DOMAIN)_$(ENV) \
		--catalog-url $(UNITY_CATALOG_URL) --source-catalog $(DOMAIN)_$(ENV) \
		--lake-root $(LAKE_ROOT) --available-now

test-streaming:
	$(PY) -m pytest tests/contract/test_avro_contracts.py tests/unit/test_kafka_cdc.py \
		tests/behavior/shell/test_streaming_ingest.py tests/unit/test_streaming_rt.py \
		tests/unit/test_rt_sql.py tests/behavior/streaming/test_streaming_rt.py \
		tests/behavior/streaming/test_streaming_rt_job.py \
		tests/behavior/shell/test_watermark_ingest.py tests/pipeline/test_streaming_pipeline.py -q

# --- Semantic layer (M4) -------------------------------------------------------
# Domain inputs live in semantic/<domain>/; generated Cube models are build/start
# artifacts under build/cube/model/ (gitignored, never committed).
SEMANTIC_DOMAINS ?= shipping finance

semantic-generate:
	PYTHONPATH=src $(PY) -m data_platform.semantic generate --domain $(DOMAIN) --env $(ENV)

semantic-models:
	for domain in $(SEMANTIC_DOMAINS); do \
		PYTHONPATH=src $(PY) -m data_platform.semantic generate --domain $$domain --env $(ENV) || exit 1; \
	done

semantic-up: semantic-models bi-grafana-dashboards
	scripts/worktree-compose.sh up -d unitycatalog trino cube superset superset-provision grafana

semantic-down:
	scripts/worktree-compose.sh stop cube superset grafana

bi-grafana-dashboards:
	PYTHONPATH=src $(PY) -m data_platform.bi render-grafana

bi-governed-render:
	PYTHONPATH=src $(PY) -m data_platform.bi render --kind governed $(if $(DOMAIN),--domain $(DOMAIN),) $(if $(JSON),--json,)

bi-governed-provision:
	PYTHONPATH=src $(PY) -m data_platform.bi provision --kind governed --tool superset $(if $(DOMAIN),--domain $(DOMAIN),)

semantic-test:
	$(PY) -m pytest tests/contract/test_semantic_models.py tests/unit/test_semantic_generation.py tests/unit/test_semantic_runtime.py -q

semantic-service-test:
	$(PY) -m pytest \
		tests/behavior/service/test_cube_semantic.py \
		tests/behavior/service/test_superset_governed_dashboards.py \
		tests/behavior/service/test_grafana_rt_dashboards.py \
		tests/behavior/service/test_semantic_stack.py \
		-m service -q

# --- BI visual-gate prototype (M4 #44; Superset vs Metabase over Cube SQL API) --
# Prototype-only services live in docker-compose.prototype.yml under the
# `bi-prototype` profile; Metabase is not a permanent stack dependency.
# Run `make semantic-up` first, then up -> provision -> status; cleanup removes
# the disposable prototype containers and volumes only. See
# docs/verification/m4/visual-gate.md.
PYTHON_BIN ?= $(PY)
TOOL ?= both

bi-prototype-up:
	PYTHON_BIN=$(PYTHON_BIN) scripts/bi_prototype.sh up

bi-prototype-provision:
	PYTHON_BIN=$(PYTHON_BIN) scripts/bi_prototype.sh provision $(TOOL)

bi-prototype-status:
	PYTHON_BIN=$(PYTHON_BIN) scripts/bi_prototype.sh status $(TOOL)

bi-prototype-down:
	PYTHON_BIN=$(PYTHON_BIN) scripts/bi_prototype.sh down

bi-prototype-cleanup:
	PYTHON_BIN=$(PYTHON_BIN) scripts/bi_prototype.sh cleanup

test-bi-prototype:
	PYTHONPATH=src $(PY) -m pytest tests/unit/test_bi_prototype.py tests/unit/test_traceability.py tests/unit/test_docs_references.py tests/unit/test_test_map.py -q

clean:
	rm -rf spark-warehouse metastore_db derby.log .pytest_cache
	find . -name __pycache__ -type d -exec rm -rf {} + 2>/dev/null; true
