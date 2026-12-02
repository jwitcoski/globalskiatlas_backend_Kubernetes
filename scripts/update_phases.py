#!/usr/bin/env python3
"""Load config/update_phases.yaml and filter region paths."""
from __future__ import annotations

from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[1]
CONFIG = REPO / "config" / "update_phases.yaml"


def load_phases(path: Path | None = None) -> list[dict]:
    cfg = path or CONFIG
    if not cfg.is_file():
        return []
    data = yaml.safe_load(cfg.read_text(encoding="utf-8")) or {}
    return list(data.get("phases") or [])


def _matches(region: str, prefixes: list[str], exclude: list[str]) -> bool:
    for skip in exclude:
        if region == skip or region.startswith(skip.rstrip("/") + "/"):
            return False
        if skip.endswith("/") and region.startswith(skip):
            return False
    for prefix in prefixes:
        if region == prefix.rstrip("/"):
            return True
        if region.startswith(prefix):
            return True
    return False


def paths_for_phase(phase: dict, all_paths: list[str]) -> list[str]:
    prefixes = list(phase.get("prefixes") or [])
    exclude = list(phase.get("exclude") or [])
    return [p for p in all_paths if _matches(p, prefixes, exclude)]


def phase_index(phases: list[dict], name: str) -> int:
    for i, phase in enumerate(phases):
        if phase.get("name") == name:
            return i
    return 0
