"""Spark Thrift Server launcher with Delta extensions for dbt-spark.

Runs Spark 4 + Delta 4 + the Delta Iceberg/UniForm converter on a local Spark
session (or inside the Compose `spark-thriftserver` service). The Delta jars
are resolved once into a repo-local Ivy cache and placed on the JVM driver
classpath *before* Spark starts, so every HiveServer2 session sees them
(`spark.jars.packages` alone is only visible to the first session's classloader).
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
import time
from pathlib import Path

from data_platform.io import uc
from data_platform.io.storage import S3Config

REPO_ROOT = Path(__file__).resolve().parents[3]

PACKAGES = (
    "io.delta:delta-spark_4.0_2.13:4.4.1,"
    "io.delta:delta-iceberg_2.13:4.4.1,"
    "io.unitycatalog:unitycatalog-spark_4.0_2.13:0.8.0,"
    "org.apache.hadoop:hadoop-aws:3.4.1"
)
DEFAULT_CONF = REPO_ROOT / "conf" / "spark-thriftserver.conf"


def _spark_bundled_artifacts() -> set[str]:
    """Artifact names already shipped inside PySpark's jars directory."""
    import pyspark

    jars_dir = Path(pyspark.__file__).resolve().parent / "jars"
    artifacts: set[str] = set()
    for jar in jars_dir.glob("*.jar"):
        match = re.match(r"^(.+?)-\d[0-9A-Za-z.\-]*\.jar$", jar.name)
        artifacts.add(match.group(1) if match else jar.name[:-4])
    return artifacts


def _ivy_artifact(jar: Path) -> tuple[str, str]:
    """Return (artifact, version) for an Ivy cache jar like `group_artifact-version.jar`."""
    stem = jar.name[:-4]
    if "_" in stem:
        _, rest = stem.split("_", 1)
    else:
        rest = stem
    match = re.match(r"^(.+?)-(\d[0-9A-Za-z.\-]*)$", rest)
    if match:
        return match.group(1), match.group(2)
    return rest, ""


def _version_key(version: str) -> tuple[int, ...]:
    parts = tuple(int(part) for part in re.findall(r"\d+", version))
    return parts or (0,)


def _needed_jars(jars: list[Path]) -> list[Path]:
    """Keep only jars Spark does not bundle, newest version, for this Spark version.

    Putting transitive Ivy jars such as Jackson 2.13 on the driver classpath
    shadows Spark 4's bundled Jackson 2.18 and breaks session-extension loading.
    Ivy caches also retain older artifact versions from prior package pins.
    """
    import pyspark

    spark_major_minor = ".".join(pyspark.__version__.split(".")[:2])
    bundled = _spark_bundled_artifacts()
    newest: dict[str, tuple[tuple[int, ...], Path]] = {}
    for jar in jars:
        artifact, version = _ivy_artifact(jar)
        if artifact in bundled:
            continue
        if artifact.startswith("delta-spark_") and not artifact.endswith(
            f"_{spark_major_minor}_2.13"
        ):
            continue
        key = _version_key(version)
        current = newest.get(artifact)
        if current is None or key > current[0]:
            newest[artifact] = (key, jar)
    return sorted(find for _, find in newest.values())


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
    """Resolve the pinned Delta/UC/S3 packages into `ivy_dir` (once) and list jars."""
    ivy_dir = Path(ivy_dir).resolve()
    marker = ivy_dir / ".resolved"
    jars = sorted(ivy_dir.rglob("*.jar"))
    marker_current = False
    if marker.exists() and jars:
        marker_lines = marker.read_text().splitlines()
        marker_current = bool(marker_lines) and marker_lines[0] == PACKAGES
    if not marker_current:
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
        marker.write_text(PACKAGES + "\n" + "\n".join(str(j) for j in jars))
    return _needed_jars(jars)


def build_spark(base_dir: Path, host: str, port: int, ivy_dir: Path):
    jars = resolve_jars(ivy_dir)
    classpath = os.pathsep.join(str(j) for j in jars)
    print(f"THRIFTSERVER_CLASSPATH jars={len(jars)}", flush=True)
    os.environ["PYSPARK_SUBMIT_ARGS"] = f"--driver-class-path {classpath} pyspark-shell"

    from pyspark.sql import SparkSession

    builder = SparkSession.builder
    for key, value in _read_conf(DEFAULT_CONF).items():
        builder = builder.config(key, value)
    s3 = S3Config.load()
    if s3:
        for key, value in s3.spark_conf().items():
            builder = builder.config(key, value)
    builder = (
        builder.appName("mde-spark-thriftserver")
        .config("spark.sql.warehouse.dir", str(base_dir / "warehouse"))
        .config(
            "spark.hadoop.javax.jdo.option.ConnectionURL",
            f"jdbc:derby:;databaseName={base_dir / 'metastore_db'};create=true",
        )
        .config("spark.driver.host", os.environ.get("SPARK_DRIVER_HOST", "localhost"))
        .config("spark.sql.hive.thriftServer.host", host)
        .config("spark.sql.hive.thriftServer.port", str(port))
        # HiveServer2 reads its port from the Hadoop/Hive configuration.
        .config("spark.hadoop.hive.server2.thrift.port", str(port))
    )
    catalog_url = os.environ.get("UNITY_CATALOG_URL", "").strip()
    if catalog_url:
        catalog = os.environ.get("UC_CATALOG", "").strip()
        if not catalog:
            raise ValueError("UC_CATALOG is required when UNITY_CATALOG_URL is set")
        builder = (
            builder.config(
                f"spark.sql.catalog.{catalog}",
                "io.unitycatalog.spark.UCSingleCatalog",
            )
            .config(f"spark.sql.catalog.{catalog}.uri", catalog_url)
            .config("spark.sql.defaultCatalog", catalog)
        )
        from data_platform.auth import UC_TOKEN, EntraOidcConfig

        entra = EntraOidcConfig.load()
        if entra is None:
            # A fresh Unity Catalog has no domain catalog yet; governed catalogs
            # are provisioned by an administrator instead.
            uc.ensure_catalog(catalog_url, catalog, token=os.environ.get(UC_TOKEN) or None)
        auth_conf = (
            entra.spark_catalog_conf(catalog, catalog_url)
            if entra
            else {f"spark.sql.catalog.{catalog}.token": os.environ.get(UC_TOKEN, "")}
        )
        for key, value in auth_conf.items():
            builder = builder.config(key, value)
    spark = builder.getOrCreate()
    for schema in ("bronze", "silver", "gold", "control", "default"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    return spark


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
