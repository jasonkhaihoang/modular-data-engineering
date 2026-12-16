.PHONY: run test install clean trino-register

PY ?= .venv/bin/python
UNITY_CATALOG_URL ?= http://localhost:8082
TRINO_URL ?= http://localhost:8081

install:
	pip install -e ".[dev]"

test:
	$(PY) -m pytest

run:
	UNITY_CATALOG_URL=$(UNITY_CATALOG_URL) $(PY) -m shipping_mart.pipeline --scale tiny

trino-register:
	TRINO_URL=$(TRINO_URL) $(PY) -m shipping_mart.io.trino

clean:
	rm -rf spark-warehouse metastore_db derby.log .pytest_cache
	find . -name __pycache__ -type d -exec rm -rf {} + 2>/dev/null; true
