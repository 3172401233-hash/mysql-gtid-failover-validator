"""Deterministic JSON and pseudo-random helpers."""

from __future__ import annotations

import hashlib
import json
import random
from typing import Any


def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def stable_id(*parts: Any) -> str:
    return sha256_text(canonical_json(parts))[:16]


def seeded_rng(seed: int) -> random.Random:
    return random.Random(seed)
