"""Canonical finance rules shared by generators, dbt vars/tests, and RT SQL."""

from __future__ import annotations

CURRENCIES = ("USD", "EUR", "GBP", "CNY")
CREDIT_RATINGS = ("A", "B", "C")
DOC_TYPES = ("INVOICE", "BILL_OF_LADING", "INSURANCE", "PACKING_LIST")
DISCREPANCY_CODES = ("NONE", "LATE_PRESENTATION", "AMOUNT_MISMATCH", "MISSING_DOCUMENT")
DISCREPANCY_REASONS = ("SELLER_PROCESS", "CARRIER_DELAY", "PORT_DELAY", "UNKNOWN")
DISCREPANCY_REASONS_BY_CODE = {
    "NONE": (),
    "LATE_PRESENTATION": DISCREPANCY_REASONS,
    "AMOUNT_MISMATCH": ("SELLER_PROCESS", "UNKNOWN"),
    "MISSING_DOCUMENT": ("SELLER_PROCESS", "UNKNOWN"),
}
GENERAL_DISCREPANCY_REASONS = ("SELLER_PROCESS", "UNKNOWN")
LATE_PRESENTATION_DOC_TYPE = "BILL_OF_LADING"
LATE_PRESENTATION_CODE = "LATE_PRESENTATION"
NO_DISCREPANCY_CODE = "NONE"


def dbt_var_mismatches(document: dict) -> list[str]:
    """Return field-level mismatches between canonical rules and a dbt project doc."""
    variables = document.get("vars") or {}
    expected = {
        "currencies": list(CURRENCIES),
        "credit_ratings": list(CREDIT_RATINGS),
        "doc_types": list(DOC_TYPES),
        "discrepancy_codes": list(DISCREPANCY_CODES),
        "discrepancy_reasons": list(DISCREPANCY_REASONS),
        "discrepancy_reasons_general": list(GENERAL_DISCREPANCY_REASONS),
    }
    return [key for key, value in expected.items() if list(variables.get(key) or []) != value]
