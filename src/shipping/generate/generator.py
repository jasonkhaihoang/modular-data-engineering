from __future__ import annotations

import random
from datetime import datetime, timedelta

from shipping.generate import (
    CPPI_YEARS,
    EVENT_TYPES,
    PORTS,
)

_EPOCH = datetime(2024, 1, 1)


def _ts(rng: random.Random) -> str:
    return (_EPOCH + timedelta(hours=rng.randint(0, 24 * 400))).strftime("%Y-%m-%dT%H:%M:%S")


def generate_vessels(rng: random.Random, n: int) -> list[dict]:
    return [
        {
            "vessel_id": f"V{i:05d}",
            "imo": f"9{rng.randint(100000, 999999)}",
            "capacity_teu": rng.choice([1000, 2500, 5000, 10000, 18000, 24000]),
        }
        for i in range(n)
    ]


def generate_voyages(rng: random.Random, vessel_ids: list[str], per_vessel: int) -> list[dict]:
    locodes = [loc for loc, _, _ in PORTS]
    voyages = []
    vid = 0
    for vessel_id in vessel_ids:
        for _ in range(per_vessel):
            origin, dest = rng.sample(locodes, 2)
            dep_dt = _EPOCH + timedelta(hours=rng.randint(0, 24 * 400))
            arr_dt = dep_dt + timedelta(hours=rng.randint(24, 24 * 30))
            dep = dep_dt.strftime("%Y-%m-%dT%H:%M:%S")
            arr = arr_dt.strftime("%Y-%m-%dT%H:%M:%S")
            voyages.append(
                {
                    "voyage_id": f"Y{vid:06d}",
                    "vessel_id": vessel_id,
                    "origin": origin,
                    "dest": dest,
                    "dep_planned": dep,
                    "dep_actual": dep,
                    "arr_planned": arr,
                    "arr_actual": arr,
                }
            )
            vid += 1
    return voyages


def generate_events(rng: random.Random, voyages: list[dict], per_voyage: int) -> list[dict]:
    events = []
    eid = 0
    for v in voyages:
        for _ in range(per_voyage):
            events.append(
                {
                    "event_id": f"E{eid:07d}",
                    "container_id": f"C{rng.randint(0, 99999):06d}",
                    "voyage_id": v["voyage_id"],
                    "port": rng.choice([v["origin"], v["dest"]]),
                    "event_type": rng.choice(list(EVENT_TYPES)),
                    "event_time": _ts(rng),
                    "teu": rng.choice([1, 1, 2, 2, 4]),
                }
            )
            eid += 1
    return events


def generate_cppi(rng: random.Random) -> list[dict]:
    rows = []
    for locode, _, _ in PORTS:
        rank = rng.randint(1, 100)
        for year in CPPI_YEARS:
            rows.append(
                {
                    "locode": locode,
                    "year": year,
                    "rank": min(350, max(1, rank + rng.randint(-5, 5))),
                    "score": round(min(100, max(0, rng.uniform(0, 100))), 2),
                    # Non-CDC reference source: updated_at drives watermark ingestion.
                    "updated_at": (_EPOCH + timedelta(days=(year - 2020) * 30)).strftime(
                        "%Y-%m-%dT%H:%M:%S"
                    ),
                }
            )
    return rows


def inject_faults(
    rng: random.Random,
    vessels: list[dict],
    voyages: list[dict],
    events: list[dict],
) -> dict[str, int]:
    counts: dict[str, int] = {}
    n_dup_vessels = max(1, len(vessels) // 10)
    for i in rng.sample(range(len(vessels)), min(n_dup_vessels, len(vessels))):
        vessels.append(dict(vessels[i]))
    counts["duplicate"] = n_dup_vessels

    n_null = max(1, len(voyages) // 20)
    for row in rng.sample(voyages, min(n_null, len(voyages))):
        row["vessel_id"] = None
    counts["null_key"] = n_null

    n_bad_ts = max(1, len(events) // 20)
    for row in rng.sample(events, min(n_bad_ts, len(events))):
        row["event_time"] = "not-a-timestamp"
    counts["bad_timestamp"] = n_bad_ts

    n_bad_loc = max(1, len(events) // 20)
    for row in rng.sample(events, min(n_bad_loc, len(events))):
        row["port"] = "XXXXX"
    counts["invalid_locode"] = n_bad_loc

    n_bad_teu = max(1, len(events) // 20)
    for row in rng.sample(events, min(n_bad_teu, len(events))):
        row["teu"] = rng.choice([0, -3])
    counts["bad_teu"] = n_bad_teu

    n_arr = max(1, len(voyages) // 20)
    for row in rng.sample(voyages, min(n_arr, len(voyages))):
        row["dep_actual"], row["arr_actual"] = row["arr_actual"], row["dep_actual"]
    counts["arr_before_dep"] = n_arr
    return counts


def generate_all(seed: int, scale: str) -> dict[str, list[dict]]:
    from shipping.generate import SCALES

    cfg = SCALES[scale]
    rng = random.Random(seed)
    vessels = generate_vessels(rng, cfg["vessels"])
    voyages = generate_voyages(rng, [v["vessel_id"] for v in vessels], cfg["voyages_per_vessel"])
    events = generate_events(rng, voyages, cfg["events_per_voyage"])
    cppi = generate_cppi(rng)
    manifest = inject_faults(rng, vessels, voyages, events)
    return {
        "vessels": vessels,
        "voyages": voyages,
        "container_events": events,
        "cppi": cppi,
        "_manifest": manifest,
    }
