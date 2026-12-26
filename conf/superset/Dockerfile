# Governed Superset image for the M4 KPI surface (#44/#45).
#
# The upstream apache/superset image does not ship a PostgreSQL driver, and the
# Cube SQL API is a Postgres-wire endpoint. Pin the base image and the driver so
# the BI surface is reproducible; the image is built locally and never committed.
# Startup dashboard provisioning runs from the separate lightweight
# conf/provision image so the repo's pinned semantic validator dependencies do
# not conflict with Superset's own sqlglot pin.
FROM apache/superset:4.1.2

USER root
RUN pip install --no-cache-dir psycopg2-binary==2.9.10 authlib==1.3.1
USER superset
