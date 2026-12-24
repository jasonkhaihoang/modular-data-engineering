"""AC-21, TC-56: service-backed Schema Registry alignment with ODCS source contracts (opt-in)."""

import pytest

from data_platform.cdc import SchemaRegistryClient, avro_schema_from_odcs
from data_platform.cdc.schema import alignment_errors
from finance.cdc import SOURCE_CONTRACT as FINANCE_CONTRACT, TOPICS as FINANCE_TOPICS
from finance.contracts.check import load_contract as load_finance_contract
from shipping.cdc import SOURCE_CONTRACT as SHIPPING_CONTRACT, TOPICS as SHIPPING_TOPICS
from shipping.contracts.check import load_contract as load_shipping_contract

pytestmark = pytest.mark.service

DOMAINS = {
    "shipping": (load_shipping_contract, SHIPPING_CONTRACT, SHIPPING_TOPICS),
    "finance": (load_finance_contract, FINANCE_CONTRACT, FINANCE_TOPICS),
}


def _all_entities():
    for domain, (load, contract_name, topics) in DOMAINS.items():
        contract = load(contract_name)
        for entity, spec in topics.items():
            yield domain, contract, entity, spec


@pytest.mark.tc("TC-56")
def test_schema_registry_live_alignment():
    """TC-56: when a registry is running, registered Avro schemas align with ODCS."""
    client = SchemaRegistryClient()
    if not client.is_up():
        pytest.skip("Schema Registry not reachable at " + client.base_url)
    for domain, contract, entity, spec in _all_entities():
        existing = client.latest(spec.value_subject)
        if existing is None:
            schema = avro_schema_from_odcs(contract, entity, namespace=domain)
            schema_id = client.register(spec.value_subject, schema)
            assert schema_id > 0
            assert client.check_compatibility(spec.value_subject, schema)
            existing = client.latest(spec.value_subject)
        assert existing is not None
        assert alignment_errors(contract, entity, existing, namespace=domain) == []
