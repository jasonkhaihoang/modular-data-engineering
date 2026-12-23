# Lightweight one-shot provisioning image for versioned BI dashboards (#45).
#
# Runs the repo's `data_platform.bi` CLI against the running Superset API. The
# pinned dependencies match pyproject.toml for the pure semantic/dashboard
# validator so it does not depend on (or conflict with) Superset's own sqlglot.
FROM python:3.11-slim

RUN pip install --no-cache-dir PyYAML==6.0.2 sqlglot==30.41.0
