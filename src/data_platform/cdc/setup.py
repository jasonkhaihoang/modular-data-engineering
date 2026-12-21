"""CDC setup CLI: register topics, Avro schemas and Debezium connectors.

Usage::

    PYTHONPATH=src python -m data_platform.cdc.setup --domain shipping \
        --bootstrap localhost:9092 \
        --registry-url http://localhost:8088/apis/ccompat/v7 \
        --connect-url http://localhost:8083 \
        --connector cdc/debezium/shipping-connector.json

Steps (idempotent):
1. create one Kafka topic per source table (default 3 partitions, natural-key config),
2. register the ODCS-derived Debezium Avro envelope under ``<topic>-value`` and
   enforce backward compatibility,
3. create/update the Debezium Kafka Connect connector from the repo config.
"""

from __future__ import annotations

import argparse
import json
from importlib import import_module
import urllib.error
import urllib.request
from pathlib import Path

from data_platform.cdc.registry import SchemaRegistryClient
from data_platform.cdc.schema import alignment_errors, avro_schema_from_odcs
from data_platform.cdc.topics import DEFAULT_BOOTSTRAP, ensure_topics, kafka_available

REPO_ROOT = Path(__file__).resolve().parents[3]


def domain_catalog(domain: str):
    """Return ``(contract, topics, contract_name)`` for a domain package.

    Domain modules are resolved dynamically so the shared platform package
    never imports a domain package at module load (domain isolation rule).
    """
    if domain not in ("shipping", "finance"):
        raise ValueError(f"unknown domain: {domain}")
    cdc = import_module(f"{domain}.cdc")
    check = import_module(f"{domain}.contracts.check")
    source_contract = cdc.SOURCE_CONTRACT
    return check.load_contract(source_contract), cdc.TOPICS, source_contract


def register_connector(connect_url: str, config: dict, timeout: int = 20) -> str:
    """Create or reconfigure a Kafka Connect connector from a Debezium JSON file."""
    name = config["name"]
    body = config["config"] if "config" in config else config
    base = connect_url.rstrip("/")
    request = urllib.request.Request(
        f"{base}/connectors/{name}/config",
        data=json.dumps(body).encode(),
        method="PUT",
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.read().decode()
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode(errors="replace")
        raise RuntimeError(
            f"Kafka Connect rejected connector {name} at {connect_url}: HTTP {exc.code} {detail}"
        ) from None
    except (urllib.error.URLError, OSError) as exc:
        raise RuntimeError(f"Kafka Connect not reachable at {connect_url}: {exc}") from None


def setup_domain(
    domain: str,
    *,
    bootstrap: str | None = None,
    registry_url: str | None = None,
    connect_url: str | None = None,
    connector_path: str | Path | None = None,
    register: bool = True,
) -> dict:
    contract, topics, contract_name = domain_catalog(domain)
    specs = list(topics.values())
    result: dict = {"domain": domain, "contract": contract_name, "topics": {}}

    if kafka_available(bootstrap or DEFAULT_BOOTSTRAP):
        result["topics"] = ensure_topics(specs, bootstrap)
    else:
        result["topics"] = {spec.name: "kafka-unavailable" for spec in specs}

    registry = SchemaRegistryClient(registry_url)
    if not registry.is_up():
        result["schemas"] = {"status": "registry-unavailable", "url": registry.base_url}
    else:
        schemas: dict[str, dict] = {}
        for spec in specs:
            subject = spec.value_subject
            existing = registry.latest(subject)
            if existing is None:
                schema = avro_schema_from_odcs(contract, spec.entity, namespace=domain)
                schema_id = registry.register(subject, schema)
                schemas[subject] = {"id": schema_id, "status": "registered"}
            else:
                errors = alignment_errors(contract, spec.entity, existing, namespace=domain)
                if errors:
                    raise RuntimeError(
                        f"{subject}: registered Avro schema is misaligned with ODCS "
                        f"{contract_name}: {errors}"
                    )
                latest = registry._req("GET", f"/subjects/{subject}/versions/latest")
                schemas[subject] = {
                    "id": int(latest.get("id", 0)),
                    "status": "aligned",
                    "name": existing.get("name"),
                }
        result["schemas"] = schemas

    if connector_path is not None:
        config = json.loads(Path(connector_path).read_text())
        if not register:
            result["connector"] = {"name": config["name"], "status": "not-registered"}
        else:
            url = connect_url or "http://localhost:8083"
            try:
                register_connector(url, config)
                result["connector"] = {"name": config["name"], "status": "registered"}
            except RuntimeError as exc:
                result["connector"] = {"name": config["name"], "status": str(exc)}
    return result


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="data_platform.cdc.setup")
    parser.add_argument("--domain", choices=["shipping", "finance"], required=True)
    parser.add_argument("--bootstrap", default=f"localhost:9092")
    parser.add_argument(
        "--registry-url", default="http://localhost:8088/apis/ccompat/v7"
    )
    parser.add_argument("--connect-url", default="http://localhost:8083")
    parser.add_argument("--connector", default=None)
    parser.add_argument("--no-register", action="store_true")
    args = parser.parse_args(argv)
    if args.connector is None:
        candidate = REPO_ROOT / "cdc" / "debezium" / f"{args.domain}-connector.json"
        args.connector = str(candidate) if candidate.exists() else None
    result = setup_domain(
        args.domain,
        bootstrap=args.bootstrap,
        registry_url=args.registry_url,
        connect_url=args.connect_url,
        connector_path=args.connector,
        register=not args.no_register,
    )
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
