#!/usr/bin/env bash
# Consistent local platform startup for Docker Desktop.
# Usage: scripts/start-platform.sh [--seed] [--streaming]
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$ROOT"

SEED=0
STREAMING=0
for arg in "$@"; do
  case "$arg" in
    --seed) SEED=1 ;;
    --streaming) STREAMING=1 ;;
    -h|--help)
      cat <<'EOF'
Usage: scripts/start-platform.sh [--seed] [--streaming]

  --seed       Run the demo shipping/finance batch pipelines into the local lake/UC.
  --streaming  Also start the opt-in streaming profile (Kafka, Apicurio, Debezium, OLTP, streaming jobs).
EOF
      exit 0
      ;;
    *) echo "error: unknown argument: $arg" >&2; exit 2 ;;
  esac
done

if [ -z "${JAVA_HOME:-}" ] && [ -d /opt/homebrew/opt/openjdk@17 ]; then
  export JAVA_HOME=/opt/homebrew/opt/openjdk@17
  export PATH="$JAVA_HOME/bin:$PATH"
fi

wait_http() {
  local name="$1" url="$2" tries="${3:-120}"
  for _ in $(seq 1 "$tries"); do
    if curl -fsS "$url" >/dev/null 2>&1; then
      echo "  ready: $name ($url)"
      return 0
    fi
    sleep 2
  done
  echo "error: $name did not become ready at $url" >&2
  return 1
}

wait_postgres() {
  for _ in $(seq 1 60); do
    local id status
    id="$(docker compose ps -q postgres 2>/dev/null || true)"
    status="$(docker inspect -f '{{.State.Health.Status}}' "$id" 2>/dev/null || true)"
    if [ "$status" = "healthy" ]; then
      echo "  ready: postgres"
      return 0
    fi
    sleep 2
  done
  echo "error: postgres did not become healthy" >&2
  return 1
}

echo "==> Generating Cube models and Grafana dashboards"
make semantic-models bi-grafana-dashboards

echo "==> Starting core serving stack"
docker compose up -d --build minio minio-init unitycatalog trino cube superset superset-provision grafana

for _ in $(seq 1 60); do
  silo_init_id="$(docker compose ps -aq minio-init 2>/dev/null || true)"
  if [ -n "$silo_init_id" ]; then
    silo_state="$(docker inspect -f '{{.State.Status}}' "$silo_init_id" 2>/dev/null || true)"
    silo_code="$(docker inspect -f '{{.State.ExitCode}}' "$silo_init_id" 2>/dev/null || true)"
    if [ "$silo_state" = "exited" ] && [ "$silo_code" = "0" ]; then
      break
    fi
    if [ "$silo_state" = "exited" ] && [ "$silo_code" != "0" ]; then
      echo "error: Silo bucket bootstrap (minio-init) failed with exit $silo_code" >&2
      exit 1
    fi
  fi
  sleep 2
done

wait_http "Unity Catalog" "http://localhost:8082/api/2.1/unity-catalog/catalogs"
wait_http "Trino" "http://localhost:8081/v1/info"

echo "==> Configuring Unity Catalog Silo storage credential/location"
make silo-uc-setup

wait_http "Cube" "http://localhost:4000/readyz"
wait_http "Superset" "http://localhost:18088/health"
wait_http "Grafana" "http://localhost:3000/api/health"

if [ "$SEED" = "1" ]; then
  echo "==> Seeding demo shipping/finance data"
  if [ -z "${JAVA_HOME:-}" ]; then
    echo "error: --seed requires JAVA_HOME (Java 17) on the host" >&2
    exit 1
  fi
  make demo-shipping
  make demo-finance
  make streaming-rt DOMAIN=shipping PRODUCT=gold_port_performance_rt
  make streaming-rt DOMAIN=finance PRODUCT=gold_document_late_presentation_ops_rt
fi

echo "==> Starting default orchestration/batch services"
docker compose up -d --build postgres airflow-scheduler airflow-webserver spark-thriftserver
wait_postgres

if ! docker compose exec -T airflow-scheduler airflow db check >/dev/null 2>&1; then
  echo "==> Initializing Airflow metadata database"
  docker compose run --rm --no-deps airflow-scheduler airflow db migrate
  docker compose up -d --force-recreate airflow-scheduler airflow-webserver
fi

wait_http "Airflow" "http://localhost:8080/health"
for _ in $(seq 1 60); do
  if bash -c '</dev/tcp/127.0.0.1/10000' 2>/dev/null; then
    echo "  ready: Spark Thrift Server (localhost:10000)"
    break
  fi
  sleep 2
done

if [ "$STREAMING" = "1" ]; then
  echo "==> Starting streaming profile"
  docker compose --profile streaming up -d --build \
    kafka apicurio debezium oltp-shipping oltp-finance \
    shipping_stream_ingest finance_stream_ingest \
    shipping_stream_transform finance_stream_transform
fi

echo "==> Platform is up"
docker compose ps
cat <<'EOF'

Endpoints:
  Unity Catalog   http://localhost:8082
  Trino           http://localhost:8081
  Cube            http://localhost:4000 (SQL localhost:15432)
  Superset        http://localhost:18088 (admin/admin)
  Grafana         http://localhost:3000  (admin/admin)
  Airflow         http://localhost:8080
  Spark Thrift    localhost:10000
EOF
