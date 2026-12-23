"""Load domain-owned Ossie inputs from `semantic/<domain>/` (shell over the pure core).

The directory holds one coverage contract (`contract.yaml`) and one canonical
Ossie model per Cube view (`<view>.ossie.yaml`). Loading is strict about YAML:
duplicate mapping keys and non-mapping documents fail instead of silently
overwriting an authored KPI definition.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

from .validation import SemanticError, SemanticModel, semantic_models

REPO_ROOT = Path(__file__).resolve().parents[3]
SEMANTIC_ROOT = REPO_ROOT / "semantic"
MODEL_SUFFIX = ".ossie.yaml"
CONTRACT_FILE = "contract.yaml"


class _UniqueKeyLoader(yaml.SafeLoader):
    """SafeLoader that rejects duplicate mapping keys."""


def _construct_mapping(loader: _UniqueKeyLoader, node: yaml.Node, deep: bool = False) -> dict:
    loader.flatten_mapping(node)
    mapping: dict[Any, Any] = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if key in mapping:
            raise SemanticError(f"duplicate YAML key '{key}'")
        mapping[key] = loader.construct_object(value_node, deep=deep)
    return mapping


_UniqueKeyLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _construct_mapping
)


def load_yaml_document(text: str, what: str) -> Any:
    """Parse one YAML document, rejecting duplicate keys and malformed syntax."""
    try:
        return yaml.load(text, Loader=_UniqueKeyLoader)
    except SemanticError:
        raise
    except yaml.YAMLError as exc:
        raise SemanticError(f"{what}: malformed YAML: {exc}") from None


def load_domain_documents(
    domain: str, semantic_root: Path | str = SEMANTIC_ROOT
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Read the domain contract and its Ossie model documents (no validation)."""
    root = Path(semantic_root) / domain
    if not root.is_dir():
        raise SemanticError(f"semantic domain '{domain}': no input directory at {root}")
    contract_path = root / CONTRACT_FILE
    if not contract_path.is_file():
        raise SemanticError(f"semantic domain '{domain}': missing contract at {contract_path}")
    contract = load_yaml_document(contract_path.read_text(), str(contract_path))
    paths = sorted(root.glob(f"*{MODEL_SUFFIX}"))
    if not paths:
        raise SemanticError(
            f"semantic domain '{domain}': no '*{MODEL_SUFFIX}' Ossie models in {root}"
        )
    documents = [load_yaml_document(path.read_text(), str(path)) for path in paths]
    return contract, documents


def validate_domain(
    domain: str, *, semantic_root: Path | str = SEMANTIC_ROOT
) -> tuple[SemanticModel, ...]:
    """Load and validate a domain's Ossie inputs against its coverage contract."""
    contract, documents = load_domain_documents(domain, semantic_root)
    return semantic_models(domain, contract, documents)
