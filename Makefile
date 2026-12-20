.PHONY: run test install clean trino-register

PY ?= .venv/bin/python
DOMAIN ?= shipping
ENV ?= dev
UNITY_CATALOG_URL ?= http://localhost:8082
TRINO_URL ?= http://localhost:8081

install:
	pip install -e ".[dev]"

test:
	$(PY) -m pytest

run:
	DOMAIN=$(DOMAIN) ENV=$(ENV) UNITY_CATALOG_URL=$(UNITY_CATALOG_URL) $(PY) -m shipping.pipeline --scale tiny

trino-register:
	DOMAIN=$(DOMAIN) ENV=$(ENV) TRINO_URL=$(TRINO_URL) $(PY) -m data_platform.io.trino

clean:
	rm -rf spark-warehouse metastore_db derby.log .pytest_cache
	find . -name __pycache__ -type d -exec rm -rf {} + 2>/dev/null; true
