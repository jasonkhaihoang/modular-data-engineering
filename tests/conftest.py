import shutil

import pytest
from pyspark.sql import SparkSession

from data_platform.auth import EntraOidcConfig
from data_platform.io.spark import get_spark


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    session = get_spark("shipping-mart-tests")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def entra() -> EntraOidcConfig:
    """Entra ID OIDC fixture (U2M + M2M); skips unless ENTRA_TENANT_ID is set."""
    config = EntraOidcConfig.load()
    if config is None:
        pytest.skip("Entra ID not configured — set ENTRA_TENANT_ID (ADR 0009)")
    return config


@pytest.fixture(scope="session")
def shipping_pipeline_lake(tmp_path_factory):
    lake = tmp_path_factory.mktemp("shipping_pipeline") / "lake"
    yield lake
    shutil.rmtree(lake, ignore_errors=True)


@pytest.fixture(scope="session")
def pipeline_out(spark, shipping_pipeline_lake):
    """One default behavior run on a temp Delta lake shared by e2e and verify tests."""
    from shipping.pipeline import run_synthetic

    return run_synthetic(spark, seed=7, scale="tiny", lake_root=shipping_pipeline_lake)


@pytest.fixture(scope="session")
def finance_pipeline_lake(tmp_path_factory):
    lake = tmp_path_factory.mktemp("finance_pipeline") / "lake"
    yield lake
    shutil.rmtree(lake, ignore_errors=True)


@pytest.fixture(scope="session")
def finance_pipeline_out(spark, finance_pipeline_lake):
    from finance.pipeline import run_synthetic

    return run_synthetic(spark, seed=7, scale="tiny", lake_root=finance_pipeline_lake)
