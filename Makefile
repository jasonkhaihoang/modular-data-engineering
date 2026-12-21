.PHONY: run run-finance test install clean trino-register trino-register-finance thriftserver dbt-silver dbt-gold dbt-build dbt-test

PY ?= .venv/bin/python
DOMAIN ?= shipping
ENV ?= dev
UNITY_CATALOG_URL ?= http://localhost:8082
TRINO_URL ?= http://localhost:8081
THRIFT_BIND_HOST ?= localhost

install:
	pip install -e ".[dev]"

test:
	$(PY) -m pytest

run:
	DOMAIN=$(DOMAIN) ENV=$(ENV) UNITY_CATALOG_URL=$(UNITY_CATALOG_URL) $(PY) -m shipping.pipeline --scale tiny

run-finance:
	DOMAIN=finance ENV=$(ENV) UNITY_CATALOG_URL=$(UNITY_CATALOG_URL) $(PY) -m finance.pipeline --scale tiny

thriftserver:
	PYTHON_BIN=$(PY) THRIFT_BIND_HOST=$(THRIFT_BIND_HOST) scripts/start_thriftserver.sh

dbt-silver:
	UNITY_CATALOG_URL=$(UNITY_CATALOG_URL) $(PY) -m data_platform.batch run --layer silver --project $(DOMAIN)

dbt-gold:
	UNITY_CATALOG_URL=$(UNITY_CATALOG_URL) $(PY) -m data_platform.batch run --layer gold --project $(DOMAIN)

dbt-build:
	UNITY_CATALOG_URL=$(UNITY_CATALOG_URL) $(PY) -m data_platform.batch build --select "tag:silver tag:gold" --project $(DOMAIN)

dbt-test:
	UNITY_CATALOG_URL=$(UNITY_CATALOG_URL) $(PY) -m data_platform.batch test --project $(DOMAIN)

trino-register:
	DOMAIN=$(DOMAIN) ENV=$(ENV) UNITY_CATALOG_URL=$(UNITY_CATALOG_URL) TRINO_URL=$(TRINO_URL) \
		$(PY) -m data_platform.io.trino

trino-register-finance:
	DOMAIN=finance ENV=$(ENV) UNITY_CATALOG_URL=$(UNITY_CATALOG_URL) TRINO_URL=$(TRINO_URL) \
		$(PY) -m data_platform.io.trino --domain finance \
		--tables lc_exposure,portfolio_summary,document_discrepancies

clean:
	rm -rf spark-warehouse metastore_db derby.log .pytest_cache
	find . -name __pycache__ -type d -exec rm -rf {} + 2>/dev/null; true
