"""Deterministic fact mining from official and pass-provider pages.

The LLM extractor only runs for categories a search round left open, and it costs a model call per
topic. Resort sites state the plain numbers in a stats box or a sentence: summit elevation, vertical,
trail and lift counts, acreage, season dates, ticket prices, the passes they honour. A regex can lift
those with the sentence they sit in, cite the real source id, and pass the same integrity gate as every
other fact. Each mined fact becomes one note for the writer, which is what the write floor counts.

No miner invents a value: the value is always a substring (or normalised form) of a quoted unit that
`validate_fact` checks against the cited page text.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Callable

from .entity import PASS_PROVIDERS, SOURCE_TIER, EntityRecord, mentions_name
from .evidence import Candidate, FactStore, _with_sources, pass_names, units
from .sources import INJECTION, SourceRegistry, now_iso

_NUM = r"(\d{1,2},\d{3}|\d{3,5})"
_LEN = r"(ft\b|feet\b|'|m\b|metres?\b|meters?\b)"
_MONTH = r"(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec)[a-z]*\.?"
_DATE = rf"{_MONTH}\s+\d{{1,2}}(?:st|nd|rd|th)?(?:,?\s+20\d\d)?"

# Snow-report rows ("12 of 116 trails open today") are conditions, not the mountain's size.
_CONDITIONS = re.compile(
    r"\b(?:open|closed|groomed|today|tonight|currently|status|yesterday|this (?:morning|weekend)|"
    r"of \d+|\d+\s*/\s*\d+|updated|report)\b",
    re.IGNORECASE,
)
_SEASON_PASS = re.compile(r"season pass|passholder|pass holder|unlimited", re.IGNORECASE)
_TICKET_WORDS = re.compile(
    r"\b(?:lift tickets?|day tickets?|day pass(?:es)?|1-day|one[- ]day|single[- ]day|adult|full[- ]day|half[- ]day)\b",
    re.IGNORECASE,
)
_MONEY = re.compile(r"([$€£])\s?(\d{2,3})(?!\d)")
_SENTENCE_SPLIT = re.compile(r"(?<=[.!?])\s+(?=[A-Z$€£])")
_NEGATIVE_PASS = re.compile(r"\b(?:not (?:valid|accepted|honou?red)|no longer|former(?:ly)?|leav\w+|excludes?)\b", re.IGNORECASE)


def _n(text: str) -> int:
    return int(text.replace(",", ""))


def _len_unit(raw: str) -> str:
    low = raw.lower()
    if low in ("'", "ft", "feet"):
        return "ft"
    return "m"


@dataclass(frozen=True)
class Miner:
    key: str
    label: str
    legacy_topic: str
    patterns: tuple[str, ...]
    # Returns the normalised value, or None to reject this match.
    value: Callable[[re.Match[str], str], str | None]
    kind: str = "text"
    legacy_field: str | None = None
    reject: re.Pattern[str] | None = None


def _elevation(m: re.Match[str], unit: str) -> str | None:
    n = _n(m.group(1))
    if n < 100 or n > 15000:
        return None
    return f"{n:,} {_len_unit(m.group(2))}"


def _vertical(m: re.Match[str], unit: str) -> str | None:
    n = _n(m.group(1))
    if n < 50 or n > 8000:
        return None
    return f"{n:,} {_len_unit(m.group(2))}"


def _count(lo: int, hi: int) -> Callable[[re.Match[str], str], str | None]:
    def pick(m: re.Match[str], unit: str) -> str | None:
        n = _n(m.group(1))
        if n < lo or n > hi:
            return None
        return str(n)

    return pick


def _acres(m: re.Match[str], unit: str) -> str | None:
    n = _n(m.group(1))
    if n < 10 or n > 20000:
        return None
    return f"{n:,} acres"


def _season(m: re.Match[str], unit: str) -> str | None:
    return re.sub(r"\s+", " ", m.group(0)).strip()


MINERS: tuple[Miner, ...] = (
    Miner(
        "summit_elevation", "Summit elevation", "other",
        (
            rf"(?:summit|peak|top)\s+(?:elevation|elev\.?|height)[^\d\n]{{0,25}}{_NUM}\s?{_LEN}",
            rf"{_NUM}\s?{_LEN}\s+(?:at the\s+)?(?:summit|peak)\b",
            rf"(?:summit|peak)\s+(?:is|sits|stands|rises)(?: at)?\s+{_NUM}\s?{_LEN}",
        ),
        _elevation, legacy_field="summit_elevation",
    ),
    Miner(
        "base_elevation", "Base elevation", "other",
        (
            rf"base\s+(?:area\s+)?(?:elevation|elev\.?)[^\d\n]{{0,25}}{_NUM}\s?{_LEN}",
            rf"{_NUM}\s?{_LEN}\s+(?:at the\s+)?base\b",
        ),
        _elevation, legacy_field="base_elevation",
    ),
    Miner(
        "vertical_drop", "Vertical drop", "other",
        (
            rf"vertical(?:\s+(?:drop|rise|descent))?[^\d\n]{{0,25}}{_NUM}\s?{_LEN}",
            rf"{_NUM}\s?{_LEN}\s+(?:of\s+)?vertical\b",
        ),
        _vertical, legacy_field="vertical_drop",
    ),
    Miner(
        "trail_count", "Number of trails", "other",
        (r"\b(\d{1,3})\s+(?:named\s+|marked\s+|ski\s+|alpine\s+|downhill\s+)?(?:trails|runs|slopes|pistes)\b",),
        _count(3, 400), legacy_field="trail_count", reject=_CONDITIONS,
    ),
    Miner(
        "lift_count", "Number of lifts", "other",
        (r"\b(\d{1,2})\s+(?:ski\s+)?(?:lifts|chairlifts|chair lifts)\b",),
        _count(1, 60), legacy_field="lift_count", reject=_CONDITIONS,
    ),
    Miner(
        "skiable_acres", "Skiable terrain", "other",
        (
            r"\b(\d{1,2},\d{3}|\d{2,4})\s+(?:skiable\s+)?acres\s+of\s+(?:skiable\s+)?(?:terrain|skiing)",
            r"\b(\d{1,2},\d{3}|\d{2,4})\s+skiable\s+acres\b",
            r"skiable\s+(?:acres|acreage|terrain)[^\d\n]{0,15}(\d{1,2},\d{3}|\d{2,4})\b",
        ),
        _acres, legacy_field="skiable_acres",
    ),
    Miner(
        "season_dates", "Season dates", "season",
        (
            rf"\b(?:opening\s+day|open(?:s|ing)?\s+(?:for the season\s+)?(?:on|from)|season\s+(?:opens|begins|starts|runs|kicks off)|"
            rf"projected\s+opening|scheduled\s+to\s+open|closing\s+day|clos(?:es|ing)\s+(?:for the season\s+)?(?:on)?|last\s+day(?:\s+of\s+the\s+season)?)"
            rf"[^.\n]{{0,25}}?\b({_DATE})",
        ),
        _season, reject=re.compile(r"\b(?:a\.?m\.?|p\.?m\.?|hours|hrs|shop|store|restaurant|pool|office)\b", re.IGNORECASE),
    ),
)

_MINER_BY_KEY = {m.key: m for m in MINERS}
MINED_LEGACY: dict[str, str] = {m.key: m.legacy_topic for m in MINERS}
MINED_LEGACY.update({"ticket_price_band": "price", "passes_named_on_site": "pass"})


def _page_is_about(rec: dict[str, Any], entity: EntityRecord) -> bool:
    if rec.get("fetch_status") != "ok" or rec.get("duplicate_of"):
        return False
    decision = (rec.get("relevance") or {}).get("decision")
    if decision == "official":
        return True
    if decision == "provider":
        blob = f"{rec.get('title', '')} {rec.get('url', '')} {(rec.get('text') or '')[:1200]}"
        return mentions_name(blob, entity.canonical_name)
    return False


def _base(entity: EntityRecord, key: str, label: str, kind: str, legacy_topic: str, legacy_field: str | None, sid: str) -> dict[str, Any]:
    return {
        "topic": key,
        "field": key,
        "label": label,
        "kind": kind,
        "entity_id": entity.entity_id,
        "retrieved_at": now_iso(),
        "season": None,
        "queries_attempted": [],
        "sources_checked": [sid],
        "notes": "mined from the resort's own page",
        "legacy_topic": legacy_topic,
        "legacy_field": legacy_field,
        "mined": True,
    }


def _pages(entity: EntityRecord, registry: SourceRegistry) -> list[tuple[dict[str, Any], int]]:
    """Eligible pages, official first, then provider destination pages."""
    out: list[tuple[dict[str, Any], int]] = []
    for rec in registry.sources.values():
        if _page_is_about(rec, entity):
            out.append((rec, SOURCE_TIER.get(rec.get("source_type", ""), 6)))
    out.sort(key=lambda p: p[1])
    return out


def _mine_numeric(entity: EntityRecord, registry: SourceRegistry, store: FactStore, pages: list[tuple[dict[str, Any], int]]) -> list[str]:
    found: list[str] = []
    for miner in MINERS:
        if store.has(miner.key):
            continue
        compiled = [re.compile(p, re.IGNORECASE) for p in miner.patterns]
        best: tuple[int, int, str, str, str] | None = None  # (tier, -score, value, quote, sid)
        for rec, tier in pages:
            for unit in units(rec.get("text") or ""):
                if len(unit) < 8 or len(unit) > 420 or INJECTION.search(unit):
                    continue
                if miner.reject and miner.reject.search(unit):
                    continue
                for pat in compiled:
                    m = pat.search(unit)
                    if not m:
                        continue
                    value = miner.value(m, unit)
                    if value is None:
                        continue
                    # A sentence that also names the resort beats a bare stats row.
                    score = 2 if mentions_name(unit, entity.canonical_name) else 1
                    cand = (tier, -score, value, unit, rec["source_id"])
                    if best is None or cand[:2] < best[:2]:
                        best = cand
                    break
        if best is None:
            continue
        tier, _neg, value, quote, sid = best
        fact = _with_sources(
            _base(entity, miner.key, miner.label, miner.kind, miner.legacy_topic, miner.legacy_field, sid),
            registry, value, "verified", [Candidate(miner.key, sid, quote, 1.0, tier)], "mined from the resort's own page",
        )
        if store.upsert(fact):
            found.append(f"{miner.key}={value}")
    return found


def _mine_prices(entity: EntityRecord, registry: SourceRegistry, store: FactStore, pages: list[tuple[dict[str, Any], int]]) -> list[str]:
    """Day-ticket price band: the lowest and highest adult/day amounts the official pages print."""
    key = "ticket_price_band"
    if store.has(key):
        return []
    amounts: list[tuple[int, str, str, str, int]] = []  # (amount, symbol, quote, sid, tier)
    for rec, tier in pages:
        if (rec.get("relevance") or {}).get("decision") != "official":
            continue
        for unit in units(rec.get("text") or ""):
            if len(unit) > 420 or INJECTION.search(unit):
                continue
            # A short block can hold the day-ticket line and the season-pass line together;
            # judge each sentence on its own so the pass price never enters the ticket band.
            for sentence in _SENTENCE_SPLIT.split(unit):
                sentence = sentence.strip()
                if not sentence or _SEASON_PASS.search(sentence) or not _TICKET_WORDS.search(sentence):
                    continue
                for m in _MONEY.finditer(sentence):
                    amt = int(m.group(2))
                    if 15 <= amt <= 400:
                        amounts.append((amt, m.group(1), sentence, rec["source_id"], tier))
    if not amounts:
        return []
    amounts.sort()
    low, high = amounts[0], amounts[-1]
    symbol = low[1]
    value = f"{symbol}{low[0]}" if low[0] == high[0] else f"{symbol}{low[0]}–{symbol}{high[0]}"
    chosen = [Candidate(key, low[3], low[2], 1.0, low[4])]
    if high[2] != low[2]:
        chosen.append(Candidate(key, high[3], high[2], 1.0, high[4]))
    fact = _with_sources(
        _base(entity, key, "Day ticket prices on the resort's site", "text", "price", "lift_ticket_band", low[3]),
        registry, value, "verified", chosen, "mined from the resort's own page",
    )
    return [f"{key}={value}"] if store.upsert(fact) else []


def _mine_pass_mentions(entity: EntityRecord, registry: SourceRegistry, store: FactStore, pages: list[tuple[dict[str, Any], int]]) -> list[str]:
    """Named mega-passes on the resort's own pages. Membership proof still comes from the provider."""
    key = "passes_named_on_site"
    if store.has(key):
        return []
    known = {label.lower() for label in PASS_PROVIDERS}
    chosen: dict[str, Candidate] = {}
    for rec, tier in pages:
        if (rec.get("relevance") or {}).get("decision") != "official":
            continue
        for unit in units(rec.get("text") or ""):
            if len(unit) < 12 or len(unit) > 420 or INJECTION.search(unit) or _NEGATIVE_PASS.search(unit):
                continue
            for name in pass_names(unit):
                low = name.lower()
                if low in known or f"{low} pass" in known:
                    chosen.setdefault(name.title() if low in ("epic", "ikon", "indy") else name, Candidate(key, rec["source_id"], unit, 1.0, tier))
    if not chosen:
        return []
    fact = _with_sources(
        _base(entity, key, "Passes named on the resort's own site", "list", "pass", None, next(iter(chosen.values())).source_id),
        registry, sorted(chosen), "verified", list(chosen.values()), "mined from the resort's own page",
    )
    return [f"{key}={', '.join(sorted(chosen))}"] if store.upsert(fact) else []


def mine_facts(entity: EntityRecord, registry: SourceRegistry, store: FactStore, emit: Callable[[str], None]) -> int:
    """Run every miner over the eligible pages. Returns how many facts landed."""
    pages = _pages(entity, registry)
    if not pages:
        return 0
    found = _mine_numeric(entity, registry, store, pages)
    found += _mine_prices(entity, registry, store, pages)
    found += _mine_pass_mentions(entity, registry, store, pages)
    if found:
        emit(f"  mined: {', '.join(found)}")
    return len(found)
