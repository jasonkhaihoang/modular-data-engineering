"""Shared dbt behavior fixtures and helpers (real temporary Delta tables)."""

from __future__ import annotations

from delta.tables import DeltaTable

from data_platform.io import writers

VESSEL_COLS = ["vessel_id", "imo", "capacity_teu"]
VOYAGE_COLS = [
    "voyage_id",
    "vessel_id",
    "origin",
    "dest",
    "dep_planned",
    "dep_actual",
    "arr_planned",
    "arr_actual",
]
EVENT_COLS = [
    "event_id",
    "container_id",
    "voyage_id",
    "port",
    "event_type",
    "event_time",
    "teu",
]
CPPI_COLS = ["locode", "year", "rank", "score", "updated_at"]

VESSELS = [
    ("V1", "9111111", 5000),
    ("V1", "9111111", 5000),
    ("V2", "9222222", -3),
    ("V3", "9333333", 0),
    ("V4", "9444444", 2500),
    ("V5", "9555555", None),
    (None, "9666666", 1000),
]

VOYAGES = [
    ("Y1", "V1", "SGSIN", "NLRTM", "2024-01-01T00:00:00", "2024-01-01T01:00:00", "2024-02-01T00:00:00", "2024-02-01T00:00:00"),
    ("Y2", "V4", "NLRTM", "USLAX", "2024-02-01T00:00:00", "2024-02-01T00:00:00", "2024-03-01T00:00:00", "2024-03-01T06:00:00"),
    ("Y3", "V1", "XXXXX", "NLRTM", "2024-01-01T00:00:00", "2024-01-01T01:00:00", "2024-02-01T00:00:00", "2024-02-01T00:00:00"),
    ("Y4", "V1", "SGSIN", "NLRTM", "2024-01-01T00:00:00", "2024-01-05T00:00:00", "2024-02-01T00:00:00", "2024-01-02T00:00:00"),
    (None, "V1", "SGSIN", "NLRTM", "2024-01-01T00:00:00", "2024-01-01T01:00:00", "2024-02-01T00:00:00", "2024-02-01T00:00:00"),
    ("Y6", None, "SGSIN", "NLRTM", "2024-01-01T00:00:00", "2024-01-01T01:00:00", "2024-02-01T00:00:00", "2024-02-01T00:00:00"),
    ("Y1", "V1", "SGSIN", "NLRTM", "2024-01-01T00:00:00", "2024-01-01T01:00:00", "2024-02-01T00:00:00", "2024-02-01T00:00:00"),
]

EVENTS = [
    ("E1", "C1", "Y1", "SGSIN", "LOAD", "2024-01-10T00:00:00", 2),
    ("E1", "C1", "Y1", "SGSIN", "LOAD", "2024-01-10T00:00:00", 2),
    ("E9", "C1", "Y1", "SGSIN", "DISCHARGE", "2024-01-12T00:00:00", 2),
    ("E8", "C1", "Y2", "NLRTM", "DISCHARGE", "2024-02-05T00:00:00", 3),
    ("E10", "C2", "Y2", "USLAX", "LOAD", "2024-02-10T00:00:00", 4),
    ("E2", "C2", "Y1", "XXXXX", "LOAD", "2024-01-01T00:00:00", 2),
    ("E3", "C3", "Y1", "SGSIN", "LOAD", "2024-01-01T00:00:00", -1),
    ("E4", "C4", "Y1", "SGSIN", "LOAD", "2024-01-01T00:00:00", None),
    (None, "C5", "Y1", "SGSIN", "LOAD", "2024-01-01T00:00:00", 2),
    ("E6", "C6", None, "SGSIN", "LOAD", "2024-01-01T00:00:00", 2),
    ("E7", "C7", "Y1", "SGSIN", "LOAD", "not-a-timestamp", 2),
]

CPPI_ROWS = [
    ("SGSIN", 2024, 1, 95.0, "2024-01-01T00:00:00"),
    ("NLRTM", 2024, 2, 90.0, "2024-01-01T00:00:00"),
]

FINANCE_APPLICANT_COLS = ["applicant_id", "applicant_name", "country", "credit_rating"]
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
    "discrepancy_reason",
]
FINANCE_PRESENTATIONS = [
    ("P1", "L1", "INVOICE", 200.0, "2024-02-10T00:00:00", "NONE", None),
    ("P2", "L1", "BILL_OF_LADING", 100.0, "2024-03-10T00:00:00", "LATE_PRESENTATION", "CARRIER_DELAY"),
    ("P3", "L2", "INVOICE", 50.0, "2024-03-15T00:00:00", "AMOUNT_MISMATCH", "SELLER_PROCESS"),
    ("P1", "L1", "INVOICE", 200.0, "2024-02-10T00:00:00", "NONE", None),
    ("P4", "L1", "PASSPORT", 10.0, "2024-02-01T00:00:00", "NONE", None),
    ("P5", "L1", "INSURANCE", 0.0, "2024-02-01T00:00:00", "NONE", None),
    ("P6", "L1", "INSURANCE", 10.0, "not-a-timestamp", "NONE", None),
    (None, "L1", "INVOICE", 10.0, "2024-02-01T00:00:00", "NONE", None),
    ("P7", None, "INVOICE", 10.0, "2024-02-01T00:00:00", "NONE", None),
    ("P8", "L1", "INVOICE", 10.0, "2024-02-01T00:00:00", "OTHER", None),
]
# TC-76 `discrepancy_reason` matrix: allowed code/reason combinations and
# disallowed combinations (including NONE with a non-null reason).
FINANCE_PRESENTATION_REASON_ROWS = [
    ("R01", "L1", "INVOICE", 100.0, "2024-02-01T00:00:00", "NONE", None),
    ("R02", "L1", "BILL_OF_LADING", 100.0, "2024-02-01T00:00:00", "LATE_PRESENTATION", "SELLER_PROCESS"),
    ("R03", "L1", "BILL_OF_LADING", 100.0, "2024-02-02T00:00:00", "LATE_PRESENTATION", "CARRIER_DELAY"),
    ("R04", "L1", "BILL_OF_LADING", 100.0, "2024-02-03T00:00:00", "LATE_PRESENTATION", "PORT_DELAY"),
    ("R05", "L1", "BILL_OF_LADING", 100.0, "2024-02-04T00:00:00", "LATE_PRESENTATION", "UNKNOWN"),
    ("R06", "L1", "INVOICE", 100.0, "2024-02-05T00:00:00", "AMOUNT_MISMATCH", "SELLER_PROCESS"),
    ("R07", "L1", "INVOICE", 100.0, "2024-02-06T00:00:00", "AMOUNT_MISMATCH", "UNKNOWN"),
    ("R08", "L1", "INSURANCE", 100.0, "2024-02-07T00:00:00", "MISSING_DOCUMENT", "SELLER_PROCESS"),
    ("R09", "L1", "INSURANCE", 100.0, "2024-02-08T00:00:00", "MISSING_DOCUMENT", "UNKNOWN"),
    ("R10", "L1", "INVOICE", 100.0, "2024-02-01T00:00:00", "NONE", "SELLER_PROCESS"),
    ("R11", "L1", "INVOICE", 100.0, "2024-02-01T00:00:00", "NONE", "UNKNOWN"),
    ("R12", "L1", "INVOICE", 100.0, "2024-02-01T00:00:00", "LATE_PRESENTATION", None),
    ("R13", "L1", "INVOICE", 100.0, "2024-02-01T00:00:00", "AMOUNT_MISMATCH", None),
    ("R14", "L1", "INVOICE", 100.0, "2024-02-01T00:00:00", "MISSING_DOCUMENT", None),
    ("R15", "L1", "INVOICE", 100.0, "2024-02-01T00:00:00", "LATE_PRESENTATION", "OTHER"),
    ("R16", "L1", "INVOICE", 100.0, "2024-02-01T00:00:00", "AMOUNT_MISMATCH", "OTHER"),
    ("R17", "L1", "INVOICE", 100.0, "2024-02-01T00:00:00", "AMOUNT_MISMATCH", "CARRIER_DELAY"),
    ("R18", "L1", "INVOICE", 100.0, "2024-02-01T00:00:00", "AMOUNT_MISMATCH", "PORT_DELAY"),
    ("R19", "L1", "INVOICE", 100.0, "2024-02-01T00:00:00", "MISSING_DOCUMENT", "CARRIER_DELAY"),
    ("R20", "L1", "INVOICE", 100.0, "2024-02-01T00:00:00", "MISSING_DOCUMENT", "PORT_DELAY"),
]
# TC-77 presentation-grain discrepancy fact fixture: duplicate presentation,
# UTC month-boundary pair, all-NONE and all-discrepancy cohorts, mixed cohort,
# and all three discrepancy codes.
FINANCE_DISCREPANCY_FACT_ROWS = [
    ("Q1", "L1", "INVOICE", 100.0, "2024-01-31T23:59:59", "NONE", None),
    (
        "Q2",
        "L1",
        "BILL_OF_LADING",
        100.0,
        "2024-02-01T00:00:00",
        "LATE_PRESENTATION",
        "CARRIER_DELAY",
    ),
    ("Q3", "L1", "INVOICE", 100.0, "2024-01-15T12:00:00", "NONE", None),
    (
        "Q4",
        "L1",
        "BILL_OF_LADING",
        100.0,
        "2024-01-20T00:00:00",
        "LATE_PRESENTATION",
        "PORT_DELAY",
    ),
    (
        "Q5",
        "L1",
        "BILL_OF_LADING",
        100.0,
        "2024-01-25T00:00:00",
        "MISSING_DOCUMENT",
        "SELLER_PROCESS",
    ),
    ("Q1", "L1", "INVOICE", 100.0, "2024-01-31T23:59:59", "NONE", None),
    ("Q6", "L1", "INVOICE", 100.0, "2024-02-02T00:00:00", "NONE", None),
    (
        "Q7",
        "L1",
        "INVOICE",
        100.0,
        "2024-02-03T00:00:00",
        "AMOUNT_MISMATCH",
        "UNKNOWN",
    ),
]


def write_shipping_bronze(spark, lake) -> None:
    frames = {
        "vessels": (VESSELS, VESSEL_COLS),
        "voyages": (VOYAGES, VOYAGE_COLS),
        "container_events": (EVENTS, EVENT_COLS),
        "cppi": (CPPI_ROWS, CPPI_COLS),
    }
    for entity, (rows, cols) in frames.items():
        writers.write_delta(
            spark.createDataFrame(rows, cols),
            lake / "shipping" / "bronze" / entity,
            mode="overwrite",
            change_data_feed=True,
        )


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


def read_table(spark, lake, domain, layer, entity):
    return spark.read.format("delta").load(str(lake / domain / layer / entity))


def sorted_rows(df, cols):
    rows = [tuple(r) for r in df.select(*cols).collect()]
    return sorted(rows, key=lambda row: tuple("" if v is None else str(v) for v in row))


def reason_counts(q):
    return {r["reason_code"]: r["count"] for r in q.groupBy("reason_code").count().collect()}


def control_versions(spark, lake):
    df = spark.read.format("delta").load(str(lake / "shipping" / "control" / "dbt_model_versions"))
    return {(r["model"], r["upstream"]): int(r["last_version"]) for r in df.collect()}


def history_versions(spark, path):
    return sorted(int(r["version"]) for r in DeltaTable.forPath(spark, str(path)).history().collect())
