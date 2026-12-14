.PHONY: run test install clean

install:
	pip install -e ".[dev]"

test:
	pytest

run:
	python -m shipping_mart.pipeline

clean:
	rm -rf spark-warehouse metastore_db derby.log .pytest_cache
	find . -name __pycache__ -type d -exec rm -rf {} + 2>/dev/null; true
