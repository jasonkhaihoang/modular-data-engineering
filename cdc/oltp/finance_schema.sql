-- Finance OLTP source tables (Postgres 16, logical replication / pgoutput).
-- Mirrors the finance ODCS source contract
-- (src/finance/contracts/specs/source_trade_finance.yaml).

CREATE TABLE IF NOT EXISTS applicants (
    applicant_id   TEXT PRIMARY KEY,
    applicant_name TEXT NOT NULL,
    country        TEXT NOT NULL,
    credit_rating  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS letters_of_credit (
    lc_id        TEXT PRIMARY KEY,
    applicant_id TEXT NOT NULL,
    currency     TEXT NOT NULL,
    amount       DOUBLE PRECISION NOT NULL,
    issue_date   TEXT NOT NULL,
    expiry_date  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS presentations (
    presentation_id  TEXT PRIMARY KEY,
    lc_id            TEXT NOT NULL,
    doc_type         TEXT NOT NULL,
    amount           DOUBLE PRECISION NOT NULL,
    presented_date   TEXT NOT NULL,
    discrepancy_code TEXT NOT NULL,
    discrepancy_reason TEXT
);

DROP PUBLICATION IF EXISTS finance_publication;
CREATE PUBLICATION finance_publication FOR TABLE applicants, letters_of_credit, presentations;
