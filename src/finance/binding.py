"""Finance domain configuration."""

from __future__ import annotations

from data_platform.domain_binding import DomainBinding
from finance.cdc import TOPICS
from finance.streaming import PRODUCTS, RT_TABLES

BINDING = DomainBinding(
    domain="finance",
    dbt_project="finance",
    source_contract="source_trade_finance",
    cdc_entities=("applicants", "letters_of_credit", "presentations"),
    batch_entities=(),
    entity_contracts=(
        ("applicants", "source_trade_finance"),
        ("letters_of_credit", "source_trade_finance"),
        ("presentations", "source_trade_finance"),
    ),
    watermark_keys=(),
    silver_tables=(
        "silver_applicants",
        "silver_letters_of_credit",
        "silver_presentations",
        "silver_applicants_quarantine",
        "silver_letters_of_credit_quarantine",
        "silver_presentations_quarantine",
        "silver_applicants_history",
    ),
    gold_tables=(
        "gold_lc_exposure",
        "gold_portfolio_summary",
        "gold_document_discrepancies_and_causes",
    ),
    rt_tables=tuple(RT_TABLES),
    contracts=(
        "source_trade_finance",
        "gold_lc_exposure",
        "gold_portfolio_summary",
        "gold_document_discrepancies_and_causes",
    ),
    topics=tuple(TOPICS.items()),
    rt_products=tuple(PRODUCTS.items()),
)
