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

SCALES = {
    "tiny": {"vessels": 20, "voyages_per_vessel": 3, "events_per_voyage": 4},
    "small": {"vessels": 200, "voyages_per_vessel": 5, "events_per_voyage": 10},
}

VESSEL_COLUMNS = ["vessel_id", "imo", "capacity_teu"]
VOYAGE_COLUMNS = [
    "voyage_id",
    "vessel_id",
    "origin",
    "dest",
    "dep_planned",
    "dep_actual",
    "arr_planned",
    "arr_actual",
]
EVENT_COLUMNS = [
    "event_id",
    "container_id",
    "voyage_id",
    "port",
    "event_type",
    "event_time",
    "teu",
]
CPPI_COLUMNS = ["locode", "year", "rank", "score", "updated_at"]
CPPI_YEARS = (2020, 2021, 2022, 2023, 2024, 2025)

FAULTS = (
    "null_key",
    "duplicate",
    "bad_timestamp",
    "invalid_locode",
    "bad_teu",
    "arr_before_dep",
)
