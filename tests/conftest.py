import pytest
from pyspark.sql import SparkSession

from data_platform import batch
from data_platform.auth import EntraOidcConfig
from data_platform.io import writers
from data_platform.io.spark import get_spark

FINANCE_APPLICANTS = [
    ("A1", "Alpha", "US", "A"),
    ("A1", "Alpha", "US", "A"),
    ("A2", "Beta", "DE", "B"),
    ("A3", "Gamma", "GB", "Z"),
    ("A4", "Delta", "CN", "C"),
    (None, "NoKey", "US", "A"),
]
FINANCE_LC_COLS = [
    "lc_id",
    "applicant_id",
    "currency",
    "amount",
    "issue_date",
    "expiry_date",
]
FINANCE_LCS = [
    ("L1", "A1", "USD", 1000.0, "2024-01-10T00:00:00", "2024-06-10T00:00:00"),
    ("L2", "A2", "EUR", 500.0, "2024-02-01T00:00:00", "2024-05-01T00:00:00"),
    ("L1", "A1", "USD", 1000.0, "2024-01-10T00:00:00", "2024-06-10T00:00:00"),
    ("L3", "A1", "JPY", 100.0, "2024-01-01T00:00:00", "2024-02-01T00:00:00"),
    ("L4", "A2", "USD", 0.0, "2024-01-01T00:00:00", "2024-02-01T00:00:00"),
    ("L5", "A3", "GBP", 200.0, "2024-03-01T00:00:00", "2024-02-01T00:00:00"),
    (None, "A1", "USD", 300.0, "2024-01-01T00:00:00", "2024-02-01T00:00:00"),
    ("L6", "A1", "USD", 300.0, "bad-date", "2024-02-01T00:00:00"),
]
FINANCE_PRESENTATION_COLS = [
    "presentation_id",
    "lc_id",
    "doc_type",
    "amount",
    "presented_date",
    "discrepancy_code",
]
FINANCE_PRESENTATIONS = [
    ("P1", "L1", "INVOICE", 200.0, "2024-02-10T00:00:00", "NONE"),
    ("P2", "L1", "BILL_OF_LADING", 100.0, "2024-03-10T00:00:00", "LATE_PRESENTATION"),
    ("P3", "L2", "INVOICE", 50.0, "2024-03-15T00:00:00", "AMOUNT_MISMATCH"),
    ("P1", "L1", "INVOICE", 200.0, "2024-02-10T00:00:00", "NONE"),
    ("P4", "L1", "PASSPORT", 10.0, "2024-02-01T00:00:00", "NONE"),
    ("P5", "L1", "INSURANCE", 0.0, "2024-02-01T00:00:00", "NONE"),
    ("P6", "L1", "INSURANCE", 10.0, "not-a-timestamp", "NONE"),
    (None, "L1", "INVOICE", 10.0, "2024-02-01T00:00:00", "NONE"),
    ("P7", None, "INVOICE", 10.0, "2024-02-01T00:00:00", "NONE"),
    ("P8", "L1", "INVOICE", 10.0, "2024-02-01T00:00:00", "OTHER"),
]


def write_finance_bronze(spark, lake) -> None:
    frames = {
        "applicants": (FINANCE_APPLICANTS, ["applicant_id", "applicant_name", "country", "credit_rating"]),
        "letters_of_credit": (FINANCE_LCS, FINANCE_LC_COLS),
        "presentations": (FINANCE_PRESENTATIONS, FINANCE_PRESENTATION_COLS),
    }
    for entity, (rows, cols) in frames.items():
        writers.write_delta(
            spark.createDataFrame(rows, cols),
            lake / "finance" / "bronze" / entity,
            mode="overwrite",
            change_data_feed=True,
        )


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
def fake_world_out(spark):
    """One default fake-world run shared by e2e and verify tests (dbt is slow)."""
    from shipping.pipeline import run_fake

    return run_fake(spark, seed=7, scale="tiny")


@pytest.fixture(scope="session")
def finance_fake_world_out(spark):
    from finance.pipeline import run_fake

    return run_fake(spark, seed=7, scale="tiny")


@pytest.fixture(scope="session")
def finance_dbt_lake(spark, tmp_path_factory):
    """Tiny dirty finance bronze fixture built through the finance dbt project."""
    lake = tmp_path_factory.mktemp("finance_dbt") / "lake"
    write_finance_bronze(spark, lake)
    proc = batch.run_dbt(
        "build", select="tag:silver tag:gold", lake_root=lake, project="finance"
    )
    return {"lake": lake, "stdout": proc.stdout}
