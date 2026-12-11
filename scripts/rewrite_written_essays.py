#!/usr/bin/env python3
"""Rewrite already-harvested essays (write + humanize only). No SearXNG.

Skips the jsonl overnight is currently writing. Safe to run beside start_na_overnight.sh.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
os.environ.setdefault("LLM_PROVIDER", "openrouter")

from resort_copy.brief import default_visitor_beats, visitor_angle  # noqa: E402
from resort_copy.ollama_client import OPENROUTER_BASE_URL, ensure_ski_env  # noqa: E402
from resort_copy.validators import story_notes  # noqa: E402
from resort_copy.writing import (  # noqa: E402
    attach_tickets_aside,
    finish_prose,
    humanize_draft,
    write_draft,
)

ROOT = Path(os.environ.get("REWRITE_SRC", "/home/lola/ski/output/ollama_resort_copy"))
DEST = Path(os.environ.get("REWRITE_DEST", str(ROOT / "rewritten_v2")))
CURRENT = Path("/home/lola/ski/current_region")
MODEL = os.environ.get("REWRITE_MODEL", "deepseek/deepseek-v4.1-flash-1017")
PASS_ID = "visitor_v2"
SKIP_NAMES = {"test50.jsonl"}
SKIP_SUBSTR = ("nemotron",)


def _log(msg: str) -> None:
    print(msg, file=sys.stderr, flush=True)


def _current_slug() -> str:
    if not CURRENT.is_file():
        return ""
    parts = CURRENT.read_text(encoding="utf-8").strip().split("\t")
    return parts[2].strip() if len(parts) >= 3 else ""


def _done_ids(path: Path) -> set[str]:
    ids: set[str] = set()
    if not path.is_file():
        return ids
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if row.get("rewrite_pass") == PASS_ID:
            key = str(row.get("winterSportsId") or row.get("resort_label") or "")
            if key:
                ids.add(key)
    return ids


def _source_files() -> list[Path]:
    files: list[Path] = []
    for path in sorted(ROOT.glob("*.jsonl")):
        name = path.name.lower()
        if name in SKIP_NAMES or any(s in name for s in SKIP_SUBSTR):
            continue
        files.append(path)
    return files


def _rewrite_row(row: dict) -> dict | None:
    if row.get("kind") == "region_overview" or row.get("pageKind") in {"state", "country"}:
        return None
    old = str(row.get("final") or row.get("contentMarkdown") or "").strip()
    if len(old) < 200:
        return None
    raw_notes = row.get("writing_notes") or row.get("notes") or []
    notes = story_notes(raw_notes)
    if not notes:
        return None
    label = str(row.get("resort_label") or "")
    tier = str(row.get("tier") or "small")
    wid = str(row.get("winterSportsId") or row.get("winter_sports_id") or "")
    angle = visitor_angle(tier, winter_sports_id=wid, resort_label=label, brief=row.get("page_brief") or "")
    beats = row.get("outline") or default_visitor_beats(row.get("page_brief") or "", 5, angle=angle)
    parts = [p.strip() for p in label.split(",")]
    name = parts[0] if parts else label
    state = parts[1] if len(parts) > 1 else None
    country = parts[2] if len(parts) > 2 else None
    draft = write_draft(
        notes,
        beats,
        resort_label=label,
        tier=tier,
        base_url=OPENROUTER_BASE_URL,
        model=MODEL,
        num_ctx=8192,
        timeout=1800,
        brief=None,
        angle=angle,
    )
    draft = humanize_draft(
        draft,
        notes,
        resort_label=label,
        tier=tier,
        base_url=OPENROUTER_BASE_URL,
        model=MODEL,
        num_ctx=8192,
        timeout=1800,
        angle=angle,
    )
    draft = finish_prose(draft, notes, name=name, country=country, state=state, tier=tier)
    final = attach_tickets_aside(draft, raw_notes, row.get("key_points"))
    if len(final.strip()) < 200:
        return None
    out = dict(row)
    out["final"] = final
    out["contentMarkdown"] = final
    out["visitor_angle"] = angle
    out["rewrite_pass"] = PASS_ID
    return out


def main() -> int:
    ensure_ski_env()
    DEST.mkdir(parents=True, exist_ok=True)
    busy = _current_slug()
    _log(f"rewrite start dest={DEST} skip_slug={busy}")
    for src in _source_files():
        slug = src.stem
        if busy and slug == busy:
            _log(f"skip in-flight {src.name}")
            continue
        dest = DEST / src.name
        done = _done_ids(dest)
        lines = src.read_text(encoding="utf-8", errors="replace").splitlines()
        wrote = 0
        for line in lines:
            if not line.strip():
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            key = str(row.get("winterSportsId") or row.get("resort_label") or "")
            if not key or key in done:
                continue
            label = row.get("resort_label")
            _log(f"write {label}")
            t0 = time.time()
            try:
                updated = _rewrite_row(row)
            except Exception as exc:  # noqa: BLE001
                _log(f"fail {label}: {exc}")
                continue
            if not updated:
                continue
            with dest.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(updated, ensure_ascii=False) + "\n")
            done.add(key)
            wrote += 1
            _log(f"ok {label} {round(time.time() - t0, 1)}s")
        if wrote:
            pub = [
                "/usr/bin/python3",
                "/home/lola/ski/repo/scripts/resort_copy/publish_region.py",
                str(dest),
            ]
            _log(f"publish {dest}")
            subprocess.run(pub, check=False, env=os.environ)
    _log("rewrite done")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
