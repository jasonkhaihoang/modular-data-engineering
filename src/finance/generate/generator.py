from __future__ import annotations

import random
from datetime import datetime, timedelta

from finance.generate import (
    COUNTRIES,
    CREDIT_RATINGS,
    CURRENCIES,
    DISCREPANCY_CODES,
    DISCREPANCY_REASONS_BY_CODE,
    DOC_TYPES,
)

_EPOCH = datetime(2024, 1, 1)


def _iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%S")


def generate_applicants(rng: random.Random, n: int) -> list[dict]:
    return [
        {
            "applicant_id": f"A{i:05d}",
            "applicant_name": f"Applicant {i:05d}",
            "country": rng.choice(COUNTRIES),
            "credit_rating": rng.choice(CREDIT_RATINGS),
        }
        for i in range(n)
    ]


def generate_letters_of_credit(
    rng: random.Random, applicants: list[dict], per_applicant: int
) -> list[dict]:
    lcs: list[dict] = []
    lid = 0
    for applicant in applicants:
        for _ in range(per_applicant):
            issue = _EPOCH + timedelta(days=rng.randint(0, 365))
            expiry = issue + timedelta(days=rng.randint(30, 365))
            lcs.append(
                {
                    "lc_id": f"L{lid:06d}",
                    "applicant_id": applicant["applicant_id"],
                    "currency": rng.choice(CURRENCIES),
                    "amount": round(rng.uniform(10_000, 2_000_000), 2),
                    "issue_date": _iso(issue),
                    "expiry_date": _iso(expiry),
                }
            )
            lid += 1
    return lcs


def generate_presentations(
    rng: random.Random, lcs: list[dict], per_lc: int
) -> list[dict]:
    presentations: list[dict] = []
    pid = 0
    for lc in lcs:
        issue = datetime.fromisoformat(lc["issue_date"])
        expiry = datetime.fromisoformat(lc["expiry_date"])
        for _ in range(per_lc):
            presented = issue + timedelta(
                seconds=rng.randint(0, max(1, int((expiry - issue).total_seconds())))
            )
            share = lc["amount"] / (per_lc * 2)
            code = rng.choices(DISCREPANCY_CODES, weights=[70, 10, 10, 10], k=1)[0]
            allowed_reasons = DISCREPANCY_REASONS_BY_CODE[code]
            reason = rng.choice(allowed_reasons) if allowed_reasons else None
            presentations.append(
                {
                    "presentation_id": f"P{pid:07d}",
                    "lc_id": lc["lc_id"],
                    "doc_type": rng.choice(DOC_TYPES),
                    "amount": round(max(1.0, rng.uniform(share * 0.5, share)), 2),
                    "presented_date": _iso(presented),
                    "discrepancy_code": code,
                    "discrepancy_reason": reason,
                }
            )
            pid += 1
    return presentations


def inject_faults(
    rng: random.Random,
    applicants: list[dict],
    lcs: list[dict],
    presentations: list[dict],
) -> dict[str, int]:
    counts: dict[str, int] = {}

    def sample(rows: list[dict], divisor: int) -> list[dict]:
        return rng.sample(rows, min(max(1, len(rows) // divisor), len(rows)))

    dup_applicants = sample(applicants, 8)
    for row in dup_applicants:
        applicants.append(dict(row))
    dup_lcs = sample(lcs, 8)
    for row in dup_lcs:
        lcs.append(dict(row))
    dup_presentations = sample(presentations, 8)
    for row in dup_presentations:
        presentations.append(dict(row))
    counts["duplicate"] = len(dup_applicants) + len(dup_lcs) + len(dup_presentations)

    null_rows = sample(lcs, 10)
    for row in null_rows:
        row["lc_id"] = None
    counts["null_key"] = len(null_rows)

    rating_rows = sample(applicants, 6)
    for row in rating_rows:
        row["credit_rating"] = "Z"
    counts["invalid_rating"] = len(rating_rows)

    currency_rows = sample(lcs, 10)
    for row in currency_rows:
        row["currency"] = "JPY"
    counts["invalid_currency"] = len(currency_rows)

    doc_rows = sample(presentations, 10)
    for row in doc_rows:
        row["doc_type"] = "PASSPORT"
    counts["invalid_doc_type"] = len(doc_rows)

    disc_rows = sample(presentations, 12)
    for row in disc_rows:
        row["discrepancy_code"] = "OTHER"
    counts["invalid_discrepancy_code"] = len(disc_rows)

    amount_rows = sample(lcs, 10) + sample(presentations, 10)
    for row in amount_rows:
        row["amount"] = rng.choice([0.0, -50.0])
    counts["bad_amount"] = len(amount_rows)

    ts_rows = sample(presentations, 10)
    for row in ts_rows:
        row["presented_date"] = "not-a-timestamp"
    counts["bad_timestamp"] = len(ts_rows)

    expiry_rows = sample(lcs, 10)
    for row in expiry_rows:
        row["issue_date"], row["expiry_date"] = row["expiry_date"], row["issue_date"]
    counts["expiry_before_issue"] = len(expiry_rows)

    return counts


def generate_all(seed: int, scale: str) -> dict[str, list[dict] | dict[str, int]]:
    from finance.generate import SCALES

    cfg = SCALES[scale]
    rng = random.Random(seed)
    applicants = generate_applicants(rng, cfg["applicants"])
    lcs = generate_letters_of_credit(rng, applicants, cfg["lcs_per_applicant"])
    presentations = generate_presentations(rng, lcs, cfg["presentations_per_lc"])
    manifest = inject_faults(rng, applicants, lcs, presentations)
    return {
        "applicants": applicants,
        "letters_of_credit": lcs,
        "presentations": presentations,
        "_manifest": manifest,
    }
