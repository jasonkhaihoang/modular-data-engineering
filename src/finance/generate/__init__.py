from __future__ import annotations

from finance.rules import (
    CREDIT_RATINGS as CREDIT_RATINGS,
    CURRENCIES as CURRENCIES,
    DISCREPANCY_CODES as DISCREPANCY_CODES,
    DISCREPANCY_REASONS as DISCREPANCY_REASONS,
    DISCREPANCY_REASONS_BY_CODE as DISCREPANCY_REASONS_BY_CODE,
    DOC_TYPES as DOC_TYPES,
)

COUNTRIES = ("US", "DE", "GB", "CN", "SG", "NL", "AE", "BR", "JP", "FR")

SCALES = {
    "tiny": {"applicants": 12, "lcs_per_applicant": 2, "presentations_per_lc": 3},
    "small": {"applicants": 120, "lcs_per_applicant": 3, "presentations_per_lc": 4},
}

APPLICANT_COLUMNS = ["applicant_id", "applicant_name", "country", "credit_rating"]
LC_COLUMNS = ["lc_id", "applicant_id", "currency", "amount", "issue_date", "expiry_date"]
PRESENTATION_COLUMNS = [
    "presentation_id",
    "lc_id",
    "doc_type",
    "amount",
    "presented_date",
    "discrepancy_code",
    "discrepancy_reason",
]

FAULTS = (
    "null_key",
    "duplicate",
    "invalid_rating",
    "invalid_currency",
    "invalid_doc_type",
    "invalid_discrepancy_code",
    "bad_amount",
    "bad_timestamp",
    "expiry_before_issue",
)
