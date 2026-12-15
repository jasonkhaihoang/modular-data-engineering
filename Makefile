.PHONY: run test install clean

PY ?= .venv/bin/python

install:
	pip install -e ".[dev]"

test:
	$(PY) -m pytest

run:
	$(PY) -m shipping_mart.pipeline --scale tiny

clean:
	rm -rf spark-warehouse metastore_db derby.log .pytest_cache
	find . -name __pycache__ -type d -exec rm -rf {} + 2>/dev/null; true
