"""CLI for versioned BI dashboards: render Cube SQL, provision Superset/Metabase.

Usage:
  python -m data_platform.bi render [--kind prototype|governed] [--domain shipping|finance] [--json]
  python -m data_platform.bi provision [--kind prototype|governed] [--tool superset|metabase|both] [--domain ...]
  python -m data_platform.bi status [--tool superset|metabase|both]
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from .metabase import MetabaseProvisioner
from .spec import (
    DOMAINS,
    PrototypeSpecError,
    load_dashboard_spec,
    load_governed_specs,
    load_prototype_specs,
    rendered_queries,
)
from .superset import SupersetProvisioner


def _selected_specs(domain: str | None, kind: str = "prototype"):
    if kind == "governed":
        return load_governed_specs(domain)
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


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    render = sub.add_parser("render", help="render Cube SQL from versioned dashboard specs")
    render.add_argument("--kind", choices=("prototype", "governed"), default="prototype")
    render.add_argument("--domain", choices=DOMAINS)
    render.add_argument("--json", action="store_true")
    render.set_defaults(func=_cmd_render)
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
