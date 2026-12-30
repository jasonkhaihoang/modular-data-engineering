from __future__ import annotations

import argparse
import json
from pathlib import Path

from data_platform.io import paths, writers
from data_platform.io.spark import get_spark
from finance.generate import APPLICANT_COLUMNS, LC_COLUMNS, PRESENTATION_COLUMNS
from finance.generate.generator import generate_all


def main(argv: list[str] | None = None) -> dict[str, int]:
    parser = argparse.ArgumentParser(prog="finance-generate")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--scale", choices=["tiny", "small"], default="tiny")
    parser.add_argument(
        "--raw-dir", type=Path, default=paths.lake_root_from_env() / "finance" / "raw"
    )
    args = parser.parse_args(argv)

    data = generate_all(args.seed, args.scale)
    manifest = data.pop("_manifest")
    columns = {
        "applicants": APPLICANT_COLUMNS,
        "letters_of_credit": LC_COLUMNS,
        "presentations": PRESENTATION_COLUMNS,
    }
    spark = get_spark("finance-mart-generate")
    counts: dict[str, int] = {}
    for entity, rows in data.items():
        df = spark.createDataFrame(rows).select(*columns[entity])
        writers.write_parquet(df, args.raw_dir / entity)
        counts[entity] = len(rows)
    manifest_path = args.raw_dir / "dirty_manifest.json"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(
        json.dumps({"seed": args.seed, "scale": args.scale, **manifest}, indent=2)
    )
    return counts


if __name__ == "__main__":
    main()
