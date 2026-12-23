"""CLI for versioned BI dashboards: render Cube SQL, provision Superset/Metabase, render Grafana JSON.

Usage:
  python -m data_platform.bi render [--kind prototype|governed|rt] [--domain shipping|finance] [--json]
  python -m data_platform.bi provision [--kind prototype|governed] [--tool superset|metabase|both] [--domain ...]
  python -m data_platform.bi render-grafana [--domain shipping|finance] [--output DIR]
  python -m data_platform.bi status [--tool superset|metabase|both]
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from .grafana import GRAFANA_DASHBOARDS_DIR, write_grafana_dashboards
from .metabase import MetabaseProvisioner
from .spec import (
    DOMAINS,
    PrototypeSpecError,
    load_dashboard_spec,
    load_governed_specs,
    load_prototype_specs,
    load_rt_dashboard_spec,
    load_rt_dashboard_specs,
    rendered_queries,
)
from .superset import SupersetProvisioner


def _selected_specs(domain: str | None, kind: str = "prototype"):
    if kind == "governed":
        return load_governed_specs(domain)
    if kind == "rt":
        if domain:
            return (load_rt_dashboard_spec(domain),)
        return load_rt_dashboard_specs()
    if domain:
        return (load_dashboard_spec(domain),)
    return load_prototype_specs()


def _provisioners(tool: str):
    selected = {
        "superset": [SupersetProvisioner],
        "metabase": [MetabaseProvisioner],
        "both": [SupersetProvisioner, MetabaseProvisioner],
    }[tool]
    return [factory() for factory in selected]


def _cmd_render(args: argparse.Namespace) -> int:
    payload: list[dict[str, Any]] = []
    for spec in _selected_specs(args.domain, args.kind):
        payload.append(
            {
                "domain": spec.domain,
                "dashboard_id": spec.id,
                "title": spec.title,
                "source_kind": spec.source_kind,
                "semantic_views": list(spec.semantic_views),
                "charts": list(rendered_queries(spec)),
            }
        )
    if args.json:
        print(json.dumps(payload, indent=2))
    else:
        for dashboard in payload:
            print(f"# {dashboard['domain']} :: {dashboard['dashboard_id']} :: {dashboard['title']}")
            for chart in dashboard["charts"]:
                print(f"- {chart['id']} [{chart['kind']}] ({chart['view']}): {chart['sql']}")
    return 0


def _cmd_provision(args: argparse.Namespace) -> int:
    results: list[dict[str, Any]] = []
    specs = _selected_specs(args.domain, args.kind)
    tool = args.tool or ("superset" if args.kind == "governed" else "both")
    for provisioner in _provisioners(tool):
        for spec in specs:
            result = provisioner.provision(spec)
            results.append(
                {
                    "tool": result.tool,
                    "domain": spec.domain,
                    "dashboard_id": result.dashboard_id,
                    "dashboard_url": result.dashboard_url,
                    "charts": list(result.charts),
                }
            )
    print(json.dumps(results, indent=2))
    return 0


def _cmd_status(args: argparse.Namespace) -> int:
    statuses: dict[str, Any] = {}
    for provisioner in _provisioners(args.tool):
        statuses[provisioner.tool] = provisioner.status()
    print(json.dumps(statuses, indent=2))
    return 0


def _cmd_render_grafana(args: argparse.Namespace) -> int:
    specs = _selected_specs(args.domain, "rt")
    paths = write_grafana_dashboards(Path(args.output), specs=specs)
    print(
        json.dumps(
            {
                "output_dir": str(Path(args.output)),
                "files": [str(path) for path in paths],
            },
            indent=2,
        )
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    render = sub.add_parser("render", help="render Cube SQL from versioned dashboard specs")
    render.add_argument("--kind", choices=("prototype", "governed", "rt"), default="prototype")
    render.add_argument("--domain", choices=DOMAINS)
    render.add_argument("--json", action="store_true")
    render.set_defaults(func=_cmd_render)
    grafana = sub.add_parser(
        "render-grafana", help="render Grafana RT operation dashboard JSON files"
    )
    grafana.add_argument("--domain", choices=DOMAINS)
    grafana.add_argument("--output", default=str(GRAFANA_DASHBOARDS_DIR))
    grafana.set_defaults(func=_cmd_render_grafana)
    provision = sub.add_parser("provision", help="provision dashboards in Superset and/or Metabase")
    provision.add_argument("--kind", choices=("prototype", "governed"), default="prototype")
    provision.add_argument("--tool", choices=("superset", "metabase", "both"), default=None)
    provision.add_argument("--domain", choices=DOMAINS)
    provision.set_defaults(func=_cmd_provision)
    status = sub.add_parser("status", help="show provisioned objects in Superset and/or Metabase")
    status.add_argument("--tool", choices=("superset", "metabase", "both"), default="both")
    status.set_defaults(func=_cmd_status)
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except PrototypeSpecError as exc:
        print(f"prototype spec error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
