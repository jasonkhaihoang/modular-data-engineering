# Prototype Superset image for the M4 visual gate (#44).
#
# The upstream apache/superset image does not ship a PostgreSQL driver, and the
# Cube SQL API is a Postgres-wire endpoint. Pin the base image and the driver so
# the prototype is reproducible; the image is built locally and never committed.
FROM apache/superset:4.1.2

USER root
RUN pip install --no-cache-dir psycopg2-binary==2.9.10
USER superset
