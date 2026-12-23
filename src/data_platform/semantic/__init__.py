"""Platform semantic layer: canonical Apache Ossie validation and Cube generation.

The platform owns the shared semantic mechanics (FR-17/FR-18, AC-27):

- pure validation of the canonical Apache Ossie model contract and each domain's
  coverage contract (`validation.py`);
- loading domain-owned, environment-agnostic Ossie inputs from
  `semantic/<domain>/` (`inputs.py`);
- deterministic generation of build-time Cube models with the pinned Apache
  Ossie Cube converter (`generation.py`).

Pinned converter provenance (recorded in `pyproject.toml` and verified by
`tests/contract/test_semantic_models.py`):

- package: `apache-ossie-cube`
- repository: https://github.com/apache/ossie-converters (`cube/` subdirectory)
- commit: `fb84844e4a24c2db009b94573c3584e628661fc1`
"""

from __future__ import annotations

from .generation import (
    DEFAULT_OUTPUT_ROOT,
    ENVIRONMENTS,
    MANIFEST_NAME,
    GenerationResult,
    build_domain_files,
    generate_domain,
    resolve_catalog,
)
from .inputs import SEMANTIC_ROOT, load_domain_documents, load_yaml_document, validate_domain
from .validation import (
    CATALOG_TOKEN,
    OSSIE_VERSION,
    SemanticError,
    SemanticModel,
    semantic_models,
    validate_domain_models,
    validate_model,
)

CONVERTER_PACKAGE = "apache-ossie-cube"
CONVERTER_REPOSITORY = "https://github.com/apache/ossie-converters"
CONVERTER_SUBDIRECTORY = "cube"
CONVERTER_COMMIT = "fb84844e4a24c2db009b94573c3584e628661fc1"

__all__ = [
    "CATALOG_TOKEN",
    "CONVERTER_COMMIT",
    "CONVERTER_PACKAGE",
    "CONVERTER_REPOSITORY",
    "CONVERTER_SUBDIRECTORY",
    "DEFAULT_OUTPUT_ROOT",
    "ENVIRONMENTS",
    "MANIFEST_NAME",
    "OSSIE_VERSION",
    "SEMANTIC_ROOT",
    "GenerationResult",
    "SemanticError",
    "SemanticModel",
    "build_domain_files",
    "generate_domain",
    "load_domain_documents",
    "load_yaml_document",
    "resolve_catalog",
    "semantic_models",
    "validate_domain",
    "validate_domain_models",
    "validate_model",
]
