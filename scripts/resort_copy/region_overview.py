"""Half-page regional overview: read finished resort copy, search the region, write once."""
from __future__ import annotations

import json
import re
import time
from pathlib import Path
from typing import Any, Callable

from . import bedrock
from .brief import default_visitor_beats
from .config import output_path
from .ollama_client import ollama_chat
from .region_pantry import build_region_pantry, pantry_path
from .sources import default_search, http_get, jina_get
from .writing import finish_prose, write_draft

LogFn = Callable[[str], None]


def overview_queries(state: str) -> list[str]:
    place = state.strip()
    return [
        f'"{place}" ski region overview',
        f'"{place}" ski country destinations',
        f'"{place}" ski resorts comparison destinations',
        f'best ski resorts in {place}',
        f'"{place}" ski season snowfall Epic Ikon Indy pass',
    ]


def overview_path(state: str) -> Path:
    slug = re.sub(r"[^a-z0-9]+", "_", state.strip().lower()).strip("_") or "region"
    return output_path("ollama_resort_copy", f"region_overview_{slug}.json")


def _load_resort_finals(jsonl_path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    if not jsonl_path.is_file():
        return rows
    for line in jsonl_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if row.get("status") not in {"complete", "thin_complete"}:
            continue
        final = str(row.get("final") or "").strip()
        if len(final) < 200:
            continue
        rows.append(
            {
                "resort_label": row.get("resort_label") or "Unknown",
                "tier": row.get("tier") or "",
                "status": row.get("status"),
                "final": final,
                "final_char_count": row.get("final_char_count") or len(final),
                "key_points": row.get("key_points") or {},
            }
        )
    return rows


def _resort_brief(resorts: list[dict[str, Any]], *, per_resort_chars: int = 520) -> str:
    """Compact digest the writer can read without eating the whole jsonl."""
    chunks: list[str] = []
    for row in resorts:
        label = str(row.get("resort_label") or "Resort")
        body = re.sub(r"\s+", " ", str(row.get("final") or "")).strip()
        # Drop the tickets aside — regional page should not become a price sheet.
        body = re.split(r"Tickets and passes\b", body, maxsplit=1)[0].strip()
        if len(body) > per_resort_chars:
            body = body[: per_resort_chars - 1].rsplit(" ", 1)[0] + "…"
        chunks.append(f"### {label}\n{body}")
    return "\n\n".join(chunks)


def _search_region_context(
    *,
    state: str,
    searxng_url: str | None,
    use_ddg: bool,
    pantry: dict[str, Any] | None,
    log: LogFn,
    max_pages: int = 8,
) -> list[dict[str, Any]]:
    """A few fresh region searches + pantry pages. Returns note-shaped dicts."""
    notes: list[dict[str, Any]] = []
    seen: set[str] = set()

    def _add(text: str, *, topic: str, url: str = "") -> None:
        body = re.sub(r"\s+", " ", (text or "")).strip()
        if len(body) < 80:
            return
        key = body[:160].lower()
        if key in seen:
            return
        seen.add(key)
        notes.append({"topic": topic, "text": body[:900], "url": url})

    if pantry:
        for page in (pantry.get("pages") or [])[:10]:
            blob = str(page.get("text") or "")[:6000]
            if not blob:
                continue
            _add(blob[:1200], topic="region", url=str(page.get("final_url") or page.get("url") or ""))

    search = default_search(searxng_url=searxng_url, use_ddg=use_ddg)
    for query in overview_queries(state):
        rows = search(query, 5) or []
        log(f"  region overview search: {query!r} -> {len(rows)} hits")
        for row in rows[:3]:
            url = str(row.get("url") or "").strip()
            snip = str(row.get("snippet") or row.get("text") or "").strip()
            if snip:
                _add(f"{row.get('title') or ''}. {snip}", topic="region", url=url)
            if not url or len(notes) >= max_pages + 12:
                continue
            result = http_get(url, 15.0)
            body = (result.body or "").strip()
            if result.status_code != 200 or len(body) < 200:
                jina = jina_get(url, timeout=22.0)
                body = (jina.body or "").strip()
                if len(body) < 200 or jina.error:
                    continue
            _add(body[:1500], topic="region", url=url)
            if sum(1 for n in notes if n.get("topic") == "region" and n.get("url")) >= max_pages:
                break
        if sum(1 for n in notes if n.get("url")) >= max_pages:
            break
    return notes


def write_region_overview(
    *,
    state: str,
    jsonl_path: Path,
    base_url: str,
    model: str,
    num_ctx: int = 8192,
    timeout: float = 180.0,
    searxng_url: str | None = None,
    use_ddg: bool = False,
    country: str | None = "United States of America",
    log: LogFn | None = None,
) -> dict[str, Any]:
    """Read finished resort pages for ``state``, search once more, write a medium plate overview."""
    emit = log or (lambda m: print(m, flush=True))
    started = time.time()
    resorts = _load_resort_finals(jsonl_path)
    if not resorts:
        raise RuntimeError(f"No complete resort finals in {jsonl_path} to summarize")

    emit(f"region overview: {len(resorts)} resort pages from {jsonl_path.name}")
    pantry: dict[str, Any] | None = None
    path = pantry_path(state)
    if path.is_file():
        try:
            pantry = json.loads(path.read_text(encoding="utf-8"))
            emit(f"region overview: reusing pantry ({len(pantry.get('pages') or [])} pages)")
        except (OSError, json.JSONDecodeError):
            pantry = None
    if pantry is None:
        pantry = build_region_pantry(
            state=state,
            searxng_url=searxng_url,
            use_ddg=use_ddg,
            log=emit,
        )

    search_notes = _search_region_context(
        state=state,
        searxng_url=searxng_url,
        use_ddg=use_ddg,
        pantry=pantry,
        log=emit,
    )
    resort_digest = _resort_brief(resorts)
    notes: list[dict[str, Any]] = [
        {
            "topic": "who",
            "text": (
                f"This regional atlas page covers {len(resorts)} ski areas in {state}. "
                "Use the resort digests below as the primary evidence for character, "
                "who each hill suits, and how the region hangs together."
            ),
        },
        *search_notes,
        {"topic": "scene", "text": resort_digest[:14000]},
    ]
    label = f"Skiing in {state}"
    if country:
        label = f"{label}, {country}"
    brief = (
        f"Write a half-page regional overview of skiing in {state}. "
        "Medium plate length. Cover the region's character, the spread of hills "
        "(destination vs local, north vs south if that matters), pass networks, "
        "season/snow personality, and who should visit which kind of mountain. "
        "Name specific resorts from the digests when they illustrate a point. "
        "Do not dump a full resort list. Do not invent ticket prices. "
        "No tickets-and-passes aside."
    )
    beat_cap = 6
    beats = default_visitor_beats(brief, beat_cap) or [
        "Overview of the region's ski character and who it suits",
        "How the mountains and towns are laid out across the state",
        "Terrain personality from family hills to destination peaks",
        "Access, passes, and how visitors typically plan a trip",
        "Lodging towns, base scenes, and the winter culture",
        "One lasting reason this region belongs on a ski atlas",
    ]
    emit(f"region overview: writing medium plate ({len(notes)} notes, {len(beats)} beats)")
    draft = write_draft(
        notes,
        beats,
        resort_label=label,
        tier="medium",
        base_url=base_url,
        model=model,
        num_ctx=max(num_ctx, 8192),
        timeout=timeout,
        brief=brief,
    )
    final = finish_prose(draft, notes, name=f"{state} skiing", country=country, state=state, tier="medium")
    # Strip a tickets aside if the model added one anyway.
    final = re.split(r"\nTickets and passes\b", final, maxsplit=1)[0].strip()
    measured = bedrock.measure_copy(final, "medium")
    country_name = country or "United States of America"
    title = state.strip()
    page_id = bedrock.wiki_state_page_id(title, country_name)
    content_md = f"# {title}\n\n{final}" if final else f"# {title}\n"
    result = {
        "kind": "region_overview",
        "pageKind": "state",
        "pageId": page_id,
        "winterSportsId": "",
        "title": title,
        "contentMarkdown": content_md,
        "resort_label": label,
        "state": state,
        "country": country_name,
        "tier": "medium",
        "status": "complete",
        "ok": True,
        "model": model,
        "source_resorts": [r["resort_label"] for r in resorts],
        "source_resort_count": len(resorts),
        "search_note_count": len(search_notes),
        "final": final,
        "final_word_count": measured["words"],
        "final_char_count": measured["characters"],
        "final_line_count": measured["lines"],
        "final_paragraph_count": measured["paragraphs"],
        "outline": beats,
        "stage_timings": {"region_overview": round(time.time() - started, 2)},
    }
    out = overview_path(state)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    emit(
        f"region overview: saved {out.name} "
        f"({result['final_char_count']} chars, {result['final_paragraph_count']} paras, "
        f"{result['stage_timings']['region_overview']}s)"
    )
    return result
