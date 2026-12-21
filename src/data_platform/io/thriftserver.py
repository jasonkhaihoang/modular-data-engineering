"""Spark Thrift Server launcher with Delta extensions for dbt-spark.

Runs Spark 4 + Delta 4 + the Delta Iceberg/UniForm converter on a local Spark
session (or inside the Compose `spark-thriftserver` service). The Delta jars
are resolved once into a repo-local Ivy cache and placed on the JVM driver
classpath *before* Spark starts, so every HiveServer2 session sees them
(`spark.jars.packages` alone is only visible to the first session's classloader).
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
PACKAGES = "io.delta:delta-spark_4.0_2.13:4.4.1,io.delta:delta-iceberg_2.13:4.4.1"
DEFAULT_CONF = REPO_ROOT / "conf" / "spark-thriftserver.conf"


def _read_conf(path: Path) -> dict[str, str]:
    conf: dict[str, str] = {}
    if not path.exists():
        return conf
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        conf[key.strip()] = value.strip()
    return conf


def resolve_jars(ivy_dir: Path) -> list[Path]:
    """Resolve the pinned Delta packages into `ivy_dir` (once) and list jars."""
    marker = ivy_dir / ".resolved"
    jars = sorted(ivy_dir.rglob("*.jar"))
    if not marker.exists() or not jars:
        ivy_dir.mkdir(parents=True, exist_ok=True)
        resolver = (
            "import sys\n"
            "from pyspark.sql import SparkSession\n"
            "(\n"
            "    SparkSession.builder.master('local[1]')\n"
            "    .appName('resolve-thriftserver-jars')\n"
            "    .config('spark.jars.ivy', sys.argv[1])\n"
            "    .config('spark.jars.packages', sys.argv[2])\n"
            "    .config('spark.ui.enabled', 'false')\n"
            "    .config('spark.sql.shuffle.partitions', '1')\n"
            "    .getOrCreate()\n"
            "    .stop()\n"
            ")\n"
        )
        subprocess.run(
            [sys.executable, "-c", resolver, str(ivy_dir), PACKAGES],
            check=True,
        )
        jars = sorted(ivy_dir.rglob("*.jar"))
        marker.write_text("\n".join(str(j) for j in jars))
    return jars


def build_spark(base_dir: Path, host: str, port: int, ivy_dir: Path):
    jars = resolve_jars(ivy_dir)
    classpath = os.pathsep.join(str(j) for j in jars)
    os.environ["PYSPARK_SUBMIT_ARGS"] = f"--driver-class-path {classpath} pyspark-shell"

    from pyspark.sql import SparkSession

    builder = SparkSession.builder
    for key, value in _read_conf(DEFAULT_CONF).items():
        builder = builder.config(key, value)
    builder = (
        builder.appName("shipping-mart-spark-thriftserver")
        .config("spark.sql.warehouse.dir", str(base_dir / "warehouse"))
        .config(
            "spark.hadoop.javax.jdo.option.ConnectionURL",
            f"jdbc:derby:;databaseName={base_dir / 'metastore_db'};create=true",
        )
        .config("spark.driver.host", os.environ.get("SPARK_DRIVER_HOST", "localhost"))
        .config("spark.sql.hive.thriftServer.host", host)
        .config("spark.sql.hive.thriftServer.port", str(port))
    )
    return builder.getOrCreate()


def main() -> None:
    host = os.environ.get("THRIFT_BIND_HOST", "localhost")
    port = int(os.environ.get("DBT_THRIFT_PORT", "10000"))
    base_dir = Path(
        os.environ.get("THRIFTSERVER_BASE_DIR", str(REPO_ROOT / ".dbt_deps" / "thriftserver"))
    ).resolve()
    base_dir.mkdir(parents=True, exist_ok=True)
    ivy_dir = Path(
        os.environ.get("THRIFTSERVER_IVY_DIR", str(REPO_ROOT / ".dbt_deps" / "ivy"))
    ).resolve()

    spark = build_spark(base_dir, host, port, ivy_dir)
    spark._jvm.org.apache.spark.sql.hive.thriftserver.HiveThriftServer2.startWithSparkSession(
        spark._jsparkSession, False
    )
    print(f"THRIFTSERVER_READY host={host} port={port}", flush=True)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        pass
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
