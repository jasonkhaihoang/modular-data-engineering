"""Canonical shipping rules shared by generators, dbt vars/tests, and RT SQL."""

from __future__ import annotations

PORTS = [
    ("SGSIN", "Singapore", "SE Asia"),
    ("CNSHA", "Shanghai", "E Asia"),
    ("CNNGB", "Ningbo-Zhoushan", "E Asia"),
    ("CNSZX", "Shenzhen", "E Asia"),
    ("KRPUS", "Busan", "NE Asia"),
    ("MYPKG", "Port Klang", "SE Asia"),
    ("NLRTM", "Rotterdam", "N Europe"),
    ("BEANR", "Antwerp-Bruges", "N Europe"),
    ("DEHAM", "Hamburg", "N Europe"),
    ("MATNG", "Tanger Med", "Med/Africa"),
    ("AEJEA", "Jebel Ali", "Middle East"),
    ("USLAX", "Los Angeles", "US West"),
    ("USLGB", "Long Beach", "US West"),
    ("USNYC", "New York–New Jersey", "US East"),
    ("BRSSZ", "Santos", "S America"),
]
LOCODE_SET = frozenset(locode for locode, _, _ in PORTS)
EVENT_TYPES = ("LOAD", "DISCHARGE", "TRANSHIP", "GATE_IN", "GATE_OUT")


def dbt_var_mismatches(document: dict) -> list[str]:
    """Return field-level mismatches between canonical rules and a dbt project doc."""
    variables = document.get("vars") or {}
    mismatches = []
    if list(variables.get("locodes") or []) != [locode for locode, _, _ in PORTS]:
        mismatches.append("locodes")
    return mismatches
