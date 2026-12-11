"""Deterministic validator for safe MySQL GTID failover behavior."""

from .acceptance import run_acceptance
from .engine import run_canonical, run_memory_pressure

__all__ = [
    "run_acceptance",
    "run_canonical",
    "run_memory_pressure",
]

__version__ = "0.1.0"
