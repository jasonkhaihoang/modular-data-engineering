import pytest
from pyspark.sql import SparkSession

from data_platform.io.spark import get_spark


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    session = get_spark("shipping-mart-tests")
    yield session
    session.stop()
