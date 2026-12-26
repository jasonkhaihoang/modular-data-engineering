from __future__ import annotations

from shipping.rules import EVENT_TYPES as EVENT_TYPES, LOCODE_SET as LOCODE_SET, PORTS as PORTS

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
