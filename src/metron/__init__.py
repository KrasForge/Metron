"""Metron: a data refinery that publishes only what passed its contract."""

from . import chora_hydrator
from .chora_hydrator import (
    CHORA_MODEL_SCHEMA,
    DatasetDigest,
    DatasetSource,
    DatasetStore,
    HydrationError,
    MetronHandle,
    ParameterBinding,
    ProvenanceTamperError,
    ProvenanceVerificationResult,
    compute_dataset_digest,
    compute_empirical_quantiles,
    compute_provenance_merkle_root,
    compute_query_sha256,
    compute_scalar_stat,
    extract_shock_vector,
    fit_lognormal,
    fit_student_t,
    format_metron_handle,
    hydrate_chora_model,
    parse_metron_handle,
    verify_hydrated_model_provenance,
)

__version__ = "0.1.0"

__all__ = [
    "CHORA_MODEL_SCHEMA",
    "DatasetDigest",
    "DatasetSource",
    "DatasetStore",
    "HydrationError",
    "MetronHandle",
    "ParameterBinding",
    "ProvenanceTamperError",
    "ProvenanceVerificationResult",
    "__version__",
    "chora_hydrator",
    "compute_dataset_digest",
    "compute_empirical_quantiles",
    "compute_provenance_merkle_root",
    "compute_query_sha256",
    "compute_scalar_stat",
    "extract_shock_vector",
    "fit_lognormal",
    "fit_student_t",
    "format_metron_handle",
    "hydrate_chora_model",
    "parse_metron_handle",
    "verify_hydrated_model_provenance",
]
