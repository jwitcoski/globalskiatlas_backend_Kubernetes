"""Sticky-question search: answer from the page pile, fetch more only on a miss.

Each sticky is a reader question. The model writes a longer grounded note when the
pile has the answer. A miss triggers a web search; new pages join the pile for later stickies.
"""
from __future__ import annotations

import json
import re
import sys
import time
from dataclasses import dataclass
from typing import Any, Callable

from .config import (
    NOTE_TEXT_MAX_WORDS,
    NOTE_TEXT_RULE,
    PAGE_FACT_WINDOW_CHARS,
    SEARCH_SYSTEM_TOKENS,
    _tier_key,
)
from .notes import split_page_windows
from .ollama_client import _chat_json
from .queries import topic_queries, add_web_snippets
from .snippets import _select_snippets
from .web_fetch import fetch_resort_pages


CheckpointCallback = Callable[[str, dict[str, Any]], None]


@dataclass(frozen=True)
class Sticky:
    id: str
    topic: str
    ask: str
    search_topics: tuple[str, ...]


# Order matters: early stickies grow the pile for later ones.
_STICKIES: tuple[Sticky, ...] = (
    Sticky(
        "setting",
        "setting",
        "What mountain range, peaks, or landscape setting is {name} in? "
        "If the page only names a range, add a vivid grounded detail from the same page.",
        ("setting",),
    ),
    Sticky(
        "year_started",
        "year_started",
        "When did {name} open or first operate as a ski area? Include the year and how it started if the page says.",
        ("year_started", "history"),
    ),
    Sticky(
        "public_or_private",
        "public_or_private",
        "Is {name} public, private, a club, municipal, or not-for-profit? Only if a page says so.",
        ("public_or_private",),
    ),
    Sticky(
        "ownership",
        "other",
        "Who owns or operates {name}? Name the company or operator only if a page says so.",
        ("history",),
    ),
    Sticky(
        "pass",
        "pass",
        "What season pass or ticket product does {name} sell for THIS hill "
        "(its own season pass, not Epic/Ikon/Indy)? Name price or what it includes if stated.",
        ("pass", "passes"),
    ),
    Sticky(
        "access",
        "access",
        "How do people get to {name}? Road, nearest named town, drive time, or airport if stated.",
        ("access",),
    ),
    Sticky(
        "price",
        "price",
        "What is a day lift ticket or adult ticket price for {name}, with currency, if stated?",
        ("price", "prices"),
    ),
    Sticky(
        "ski_school",
        "other",
        "Does {name} have a ski school or lessons? Where on the mountain, and who they are for, if stated.",
        ("school", "ski_instructors"),
    ),
    Sticky(
        "rentals",
        "other",
        "Does {name} offer ski or snowboard rentals? Where, if stated.",
        ("rentals",),
    ),
    Sticky(
        "terrain_park",
        "other",
        "Does {name} have a terrain park, freestyle park, or slopestyle course? "
        "Name the park if stated; only if a page says yes or no clearly.",
        ("terrain", "terrain_park"),
    ),
    Sticky(
        "childcare",
        "other",
        "Does {name} offer childcare, a kids club, daycare, or babysitting "
        "for young children? Only if a page says.",
        ("school", "childcare"),
    ),
    Sticky(
        "nordic_glacier",
        "other",
        "Does {name} have nordic or cross-country ski trails, or glacier "
        "skiing? Only if a page says.",
        ("terrain", "nordic", "glacier"),
    ),
    Sticky(
        "lodging",
        "lodging",
        "What lodging is at or near {name}? Hotels, village, ski-in ski-out, pools, or nightly rates if stated.",
        ("lodging",),
    ),
    Sticky(
        "who",
        "who",
        "Who is {name} best for — beginners, families, intermediates, experts — according to the pages?",
        ("who", "terrain"),
    ),
    Sticky(
        "scene",
        "scene",
        "What is the on-mountain or village scene at {name}? Terrain character, parks, nightlife, or a signature run.",
        ("scene", "terrain"),
    ),
    Sticky(
        "season",
        "other",
        "When does {name} usually open and close, or what is notable about its season or snowmaking?",
        ("season",),
    ),
    Sticky(
        "famous_people",
        "famous_people",
        "Which famous skier, race, or notable person is tied to {name} if a page says?",
        ("people",),
    ),
    Sticky(
        "night_tubing",
        "scene",
        "Does {name} offer night skiing or snow tubing? Only if a page says yes or no clearly.",
        ("night", "snowtubing"),
    ),
    Sticky(
        "food",
        "scene",
        "Where do people eat at {name}? A named lodge, village restaurants, or mountain lunch if stated.",
        ("food", "scene"),
    ),
    Sticky(
        "review",
        "review",
        "What do visitors or guides praise or warn about at {name}, if a page says?",
        ("scene",),
    ),
    Sticky(
        "history_color",
        "other",
        "One grounded history or name-origin story about {name} that is not only the opening year.",
        ("history",),
    ),
    Sticky(
        "linked_area",
        "other",
        "Is {name} linked to another ski area or peak with shared tickets? Name it only if stated.",
        ("terrain",),
    ),
    Sticky(
        "signature",
        "scene",
        "A signature trail, peak, event, or tradition at {name} that would make someone want to visit.",
        ("scene", "people"),
    ),
)


# Large stays below the 22-note write floor (config.write_floor_for).
_TIER_STICKY_COUNT = {"small": 12, "medium": 18, "large": 21}
# When a region pantry already seeded research, sticky is diminishing returns.
_TIER_STICKY_COUNT_LEAN = {"small": 4, "medium": 6, "large": 8}


def stickies_for_tier(tier: str, *, lean: bool = False) -> list[Sticky]:
    table = _TIER_STICKY_COUNT_LEAN if lean else _TIER_STICKY_COUNT
    default = 6 if lean else 16
    return list(_STICKIES[: table.get(_tier_key(tier), default)])


def _page_text(snippet: dict[str, Any]) -> str:
    return str(snippet.get("body") or snippet.get("text") or "").strip()


# Filler from the sticky prompt template. Do NOT put topic words here (ticket, price, pass…).
_ASK_STOP = frozenset(
    """
    what when where which does have from with that this only page pages says said stated
    include named name resort mountain people about best they them their according visitor
    guides praise warn clearly offered offer offers includes first operate operated
    area areas then keep vivid grounded detail same range age lessons meet
    invent recite return found false true text snippet ids indexed
    question answer answers reader atlas entry sentences sentence
    """.split()
)

_FACT_URL_BITS = (
    "lift-ticket",
    "lift_ticket",
    "lift-tickets",
    "/tickets",
    "/rates",
    "season-pass",
    "day-pass",
    "/pass",
    "ikonpass",
    "epicpass",
    "indyskipass",
    "mountaincollective",
)


def _ask_terms(ask: str, name: str) -> list[str]:
    """Question words only — never the resort name, never filler verbs."""
    name_parts = set(re.findall(r"[a-z]{3,}", (name or "").lower()))
    out: list[str] = []
    seen: set[str] = set()
    for word in re.findall(r"[a-z]{4,}", ask.lower()):
        if word in _ASK_STOP or word in name_parts or word in seen:
            continue
        seen.add(word)
        out.append(word)
    return out


def _score_page(snippet: dict[str, Any], ask: str, *, name: str = "") -> int:
    """Prefer pages whose URL/body match the *question*, not pages that merely name the resort."""
    blob = f"{snippet.get('title') or ''} {_page_text(snippet)}".lower()
    url = str(snippet.get("url") or "").lower()
    score = 0
    if snippet.get("fetched") or snippet.get("body"):
        score += 4
    src = str(snippet.get("source") or "")
    if src in {"official", "pass_provider"}:
        score += 10
    if any(bit in url for bit in _FACT_URL_BITS):
        score += 8
    if src == "wikipedia":
        score += 1
    if src == "stay22":
        score += 1
    terms = _ask_terms(ask, name)
    hits = sum(1 for word in terms if word in blob)
    score += hits * 4
    if terms and hits == 0:
        score -= 6
    return score


def _score_window(window: str, terms: list[str]) -> int:
    low = window.lower()
    return sum(3 for word in terms if word in low)


def _pile_windows(
    snippets: list[dict[str, Any]],
    *,
    ask: str,
    max_chars: int,
    name: str = "",
) -> tuple[str, list[str]]:
    """Best windows for one sticky: rank by question terms, not resort-name overlap."""
    terms = _ask_terms(ask, name)
    ranked = sorted(snippets, key=lambda s: _score_page(s, ask, name=name), reverse=True)
    chunks: list[tuple[int, str, str]] = []
    for snippet in ranked[:12]:
        text = _page_text(snippet)
        if len(text) < 120:
            continue
        sid = str(snippet.get("id") or "")
        for window in split_page_windows(text, size=PAGE_FACT_WINDOW_CHARS, limit=6):
            chunks.append((_score_window(window, terms), sid, window))
    chunks.sort(key=lambda c: c[0], reverse=True)
    picked: list[str] = []
    used_ids: list[str] = []
    used = 0
    for win_score, sid, window in chunks:
        if terms and win_score <= 0 and picked:
            # Keep at most one zero-hit window once we already have on-topic text.
            continue
        block = f"[{sid}]\n{window}"
        if used and used + 2 + len(block) > max_chars:
            continue
        picked.append(block)
        if sid and sid not in used_ids:
            used_ids.append(sid)
        used += len(block) + 2
        if used >= max_chars or len(picked) >= 10:
            break
    return "\n\n".join(picked), used_ids


def _answer_sticky(
    sticky: Sticky,
    *,
    pile_block: str,
    resort_label: str,
    name: str,
    base_url: str,
    model: str,
    num_ctx: int,
    timeout: float,
) -> dict[str, Any] | None:
    system = (
        f"You answer one sticky question for a ski atlas entry about {name}. "
        "Use only INDEXED_PAGES. Output one JSON object and nothing else: "
        '{"found":true,"text":"two to four sentences","snippet_ids":["W1"]}. '
        + NOTE_TEXT_RULE
        + " "
        "When found is true, text is a longer sticky note (up to "
        f"{NOTE_TEXT_MAX_WORDS} words): first answer the question, "
        "then keep a vivid grounded detail from the same pages (range age, where lessons meet, "
        "a named lodge, a price with currency, ski-in ski-out, a pool — only if stated). "
        "Copy names, years, distances, and prices exactly. "
        "Prefer the official resort website for current hours and ticket prices; use "
        "3rd-party ski publications (Secondary Source) for ownership changes, lift upgrades, "
        "pass networks, snowmaking history, and season opening/closing dates when the "
        "official site is silent. "
        "Do not invent. Do not recite vertical, lift counts, trail counts, or acreage. "
        "If INDEXED_PAGES do not answer the question, return {\"found\":false,\"text\":\"\",\"snippet_ids\":[]}."
    )
    user = (
        f"Resort: {resort_label}\n"
        f"STICKY ({sticky.id}): {sticky.ask.format(name=name)}\n\n"
        f"INDEXED_PAGES:\n{pile_block}\n"
    )
    try:
        payload = _chat_json(
            base_url=base_url,
            model=model,
            system_text=system,
            user_text=user,
            temperature=0.1,
            num_predict=700,
            num_ctx=num_ctx,
            timeout=timeout,
            json_format=True,
        )
    except Exception as exc:
        from .ollama_client import OpenRouterDailyCapError

        if isinstance(exc, OpenRouterDailyCapError):
            raise
        if not isinstance(exc, (RuntimeError, json.JSONDecodeError, TimeoutError)):
            raise
        print(f"    sticky {sticky.id} failed: {exc}", file=sys.stderr, flush=True)
        return None
    if not payload.get("found"):
        return None
    text = str(payload.get("text") or "").strip()
    if len(text) < 40:
        return None
    ids = payload.get("snippet_ids")
    if not isinstance(ids, list):
        ids = []
    return {
        "topic": sticky.topic,
        "text": text,
        "snippet_ids": [str(x).strip() for x in ids if str(x).strip()],
        "sticky": sticky.id,
    }


def _grow_pile_for_sticky(
    sticky: Sticky,
    snippets: list[dict[str, Any]],
    *,
    name: str,
    state: str | None,
    country: str | None,
    tier: str,
    page_limit: int,
) -> int:
    """Search and fetch more pages when a sticky misses. Returns newly fetched count."""
    before = len(snippets)
    before_fetched = sum(1 for s in snippets if s.get("fetched"))
    queries = topic_queries(name, state, country, list(sticky.search_topics), tier=tier)
    add_web_snippets(snippets, queries)
    added_urls = len(snippets) - before
    fetched = fetch_resort_pages(snippets, name=name, state=state, limit=page_limit)
    print(
        f"    sticky {sticky.id}: searched, +{added_urls} urls, fetched {fetched} "
        f"(pile pages {before_fetched} -> {sum(1 for s in snippets if s.get('fetched'))})",
        file=sys.stderr,
        flush=True,
    )
    return fetched


def run_sticky_search(
    snippets: list[dict[str, Any]],
    *,
    resort_label: str,
    name: str,
    state: str | None,
    country: str | None,
    tier: str,
    base_url: str,
    model: str,
    num_ctx: int,
    timeout: float,
    use_ddg: bool,
    page_limit: int,
    char_target: int,
    checkpoint: CheckpointCallback | None = None,
    existing_notes: list[dict[str, Any]] | None = None,
    lean: bool = False,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any], int]:
    """Walk stickies against a growing page pile. Returns trimmed, notes, key_points, dropped."""
    notes = list(existing_notes or [])
    have = {str(n.get("sticky") or "") for n in notes if n.get("sticky")}
    stickies = [s for s in stickies_for_tier(tier, lean=lean) if s.id not in have]
    if not stickies:
        trimmed, dropped = _select_snippets(
            snippets, limit=max(8, page_limit), chars=650, name=name, state=state, country=country
        )
        return trimmed, notes, {}, dropped
    # Seed the pile: read the best pages we already have URLs for.
    fetch_resort_pages(snippets, name=name, state=state, limit=page_limit)
    reply_tokens = 700
    budget = int((num_ctx - reply_tokens - SEARCH_SYSTEM_TOKENS) * 3.2)
    budget = max(3500, min(budget, 12000))

    critical = {"price", "pass", "access", "year_started", "setting"}
    for index, sticky in enumerate(stickies, start=1):
        ask = sticky.ask.format(name=name)
        pile_block, _ids = _pile_windows(snippets, ask=ask, max_chars=budget, name=name)
        print(
            f"  sticky {index}/{len(stickies)} {sticky.id}: "
            f"{sum(1 for s in snippets if s.get('fetched'))} indexed pages, "
            f"{len(pile_block)} chars in prompt",
            file=sys.stderr,
            flush=True,
        )
        note = None
        if pile_block:
            started = time.time()
            note = _answer_sticky(
                sticky,
                pile_block=pile_block,
                resort_label=resort_label,
                name=name,
                base_url=base_url,
                model=model,
                num_ctx=num_ctx,
                timeout=timeout,
            )
            print(
                f"    sticky {sticky.id}: "
                f"{'hit' if note else 'miss'} in {round(time.time() - started)}s",
                file=sys.stderr,
                flush=True,
            )
        if note is None and use_ddg:
            _grow_pile_for_sticky(
                sticky,
                snippets,
                name=name,
                state=state,
                country=country,
                tier=tier,
                page_limit=page_limit,
            )
            pile_block, _ids = _pile_windows(snippets, ask=ask, max_chars=budget, name=name)
            if pile_block:
                started = time.time()
                note = _answer_sticky(
                    sticky,
                    pile_block=pile_block,
                    resort_label=resort_label,
                    name=name,
                    base_url=base_url,
                    model=model,
                    num_ctx=num_ctx,
                    timeout=timeout,
                )
                print(
                    f"    sticky {sticky.id} after fetch: "
                    f"{'hit' if note else 'miss'} in {round(time.time() - started)}s",
                    file=sys.stderr,
                    flush=True,
                )
        if note is not None:
            notes.append(note)
        if checkpoint is not None:
            checkpoint(
                f"sticky_{sticky.id}",
                {
                    "notes": notes,
                    "progress": {
                        "sticky_id": sticky.id,
                        "sticky_index": index,
                        "indexed_pages": sum(1 for s in snippets if s.get("fetched")),
                    },
                },
            )
        have_topics = {str(n.get("topic") or "") for n in notes}
        if sum(len(n["text"]) for n in notes) >= char_target and critical.issubset(have_topics):
            print(
                f"  sticky search reached note character target "
                f"({sum(len(n['text']) for n in notes)}/{char_target}) with critical topics",
                file=sys.stderr,
                flush=True,
            )
            break

    trimmed, dropped = _select_snippets(
        snippets, limit=max(8, page_limit), chars=650, name=name, state=state, country=country
    )
    return trimmed, notes, {}, dropped
