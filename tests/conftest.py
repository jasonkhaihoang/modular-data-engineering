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
