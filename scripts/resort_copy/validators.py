"""Field checks, entity and marketing filters, length, and the deterministic critic.

These rules run in ordinary Python. They do not invent resort facts.
"""
from __future__ import annotations

import re
from datetime import date
from typing import Any

from . import bedrock
from .entity import mentions_name

OWNERSHIP_ALLOWED = ("public", "private", "municipal", "not-for-profit", "unknown")

_OPENING = re.compile(
    r"\b(?:open(?:ed|ing|s)?|found(?:ed|ing)?|establish(?:ed|ment)?|built|began|"
    r"inaugurat\w*|first (?:ski|season|chairlift|lift))\b",
    re.IGNORECASE,
)
_YEAR_REJECT = re.compile(
    r"post office|postal|timestamp|scraped|schema\.org|dateModified|updated at|"
    r"railway station|church opened|school opened",
    re.IGNORECASE,
)
_ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")
_MARKETING = re.compile(
    r"most extraordinary|world-class|world class|hidden gem|\bnestled\b|"
    r"best ski|once-in-a-lifetime|unforgettable|bucket list|"
    r"download (?:the|our) app|\bsknowed\b|steak and malbec|finest ski|"
    r"premier destination|book now|limited time|you(?:'|’)ll love|"
    r"top destination for",
    re.IGNORECASE,
)
_PRICE_TOPIC = re.compile(r"day pass|lift ticket|day ticket|season pass|admission|ticket price", re.IGNORECASE)
_EMPTY_FACT = re.compile(
    r"no specific information|not found in search|no information is provided|"
    r"pages? (?:do not|don't) (?:say|mention)",
    re.IGNORECASE,
)
_ENCYCLOPEDIA = re.compile(
    r"transient dominant vegetation|vegetation types of|vegetation forms of",
    re.IGNORECASE,
)
_CURRENCY = re.compile(
    r"(?:[$€£¥])\s?\d|\d[\d.,]*\s?(?:USD|CAD|AUD|NZD|EUR|GBP|CHF|JPY|SEK|NOK|KRW)\b|"
    r"\b(?:USD|CAD|AUD|NZD|EUR|GBP|CHF|JPY|SEK|NOK)\s?\$?\s?\d",
    re.IGNORECASE,
)
_DISTANCE_TOPIC = re.compile(r"\b(?:from|drive|airport|away|kilomet|minutes from)\b", re.IGNORECASE)
_DISTANCE_UNIT = re.compile(
    r"\d[\d.,]*\s*(?:km|kilomet(?:er|re)s?|mi|miles?|minutes?|mins?|hours?|hrs?)\b",
    re.IGNORECASE,
)
_KM = re.compile(r"\b(\d{2,4})\s*(km|kilomet(?:er|re)s?)\b", re.IGNORECASE)
_RESELLER = ("liftopia.", "tripadvisor.", "booking.com", "sknowed", "expedia.", "hotels.com")
_PASS_OK = ("epicpass.com", "ikonpass.com", "indyskipass.com", "wikipedia.org", "mountaincollective.com")
_CLICHE = re.compile(r"\b(?:nestled|hidden gem|world-class|world class)\b", re.IGNORECASE)
_MOOD = re.compile(
    r"\b(?:fireplaces?|cozy|cosy|hot cocoa|crisp air|winter wonderland|breathtaking)\b",
    re.IGNORECASE,
)
_PLACEHOLDER = re.compile(
    r"^(?:a venir|à venir|a-venir|tbd|tba|todo|unknown|n/?a|test|placeholder|coming soon|"
    r"unnamed|no name|ski area|resort)$",
    re.IGNORECASE,
)
_PROPER = re.compile(r"\b([A-Z][A-Za-z0-9'’-]{3,}(?:\s+[A-Z][A-Za-z0-9'’-]{3,})*)\b")
_STOP_PROPER = frozenset(
    "The This That These Those When Where While After Before During January February March April "
    "May June July August September October November December Monday Tuesday Wednesday Thursday "
    "Friday Saturday Sunday Today Resort Mountain Mount Ski Area Club Pass Valley Lake River "
    "North South East West".split()
)

_COUNTRIES = (
    "afghanistan", "albania", "andorra", "argentina", "australia", "austria", "belgium", "bolivia",
    "bosnia", "bulgaria", "canada", "chile", "china", "croatia", "czechia", "czech republic",
    "denmark", "finland", "france", "georgia", "germany", "greece", "hungary", "iceland", "india",
    "iran", "ireland", "italy", "japan", "kazakhstan", "lesotho", "liechtenstein", "lithuania",
    "luxembourg", "mexico", "mongolia", "montenegro", "morocco", "nepal", "netherlands",
    "new zealand", "north macedonia", "norway", "pakistan", "poland", "portugal", "romania",
    "russia", "serbia", "slovakia", "slovenia", "south africa", "south korea", "spain", "sweden",
    "switzerland", "turkey", "ukraine", "united kingdom", "united states", "united states of america",
)

_COUNTRY_ALIASES = {
    "united states": ("united states", "usa", "u.s."),
    "united states of america": ("united states", "usa", "u.s."),
    "united kingdom": ("united kingdom", "uk", "u.k.", "scotland", "england", "wales"),
    "czech republic": ("czech", "czechia"),
    "czechia": ("czech", "czech republic"),
    "south korea": ("south korea", "korea"),
    "republic of korea": ("south korea", "korea"),
}

MEDIUM_SECTIONS = ("history", "access", "town", "terrain", "prices", "lodging", "scene", "who")
LARGE_SECTIONS = (
    "history", "access", "town", "terrain", "lifts", "prices", "passes",
    "lodging", "season", "school", "scene", "food", "who",
)


def current_year() -> int:
    return date.today().year


def is_placeholder_name(name: str) -> tuple[bool, str]:
    """True when the label is not a resort name and should be skipped."""
    text = re.sub(r"\s+", " ", (name or "").strip())
    if len(text) < 3:
        return True, "name_too_short"
    if _PLACEHOLDER.match(text):
        return True, "placeholder_name"
    if re.fullmatch(r"[\d\W_]+", text):
        return True, "name_not_words"
    return False, ""


def opening_year(text: str, *, now_year: int | None = None) -> int | None:
    """A 4-digit opening year, or None when the sentence is a timestamp or another event."""
    if not text or _ISO_DATE.search(text) or _YEAR_REJECT.search(text):
        return None
    if not _OPENING.search(text):
        return None
    hi = now_year if now_year is not None else current_year()
    found = [int(y) for y in re.findall(r"\b(18[5-9]\d|19\d{2}|20\d{2})\b", text)]
    found = [y for y in found if 1850 <= y <= hi]
    if not found:
        return None
    return found[0]


def ownership_kind(text: str) -> str | None:
    """Map a sentence onto the allowed ownership set, or None if it is not about ownership."""
    low = (text or "").lower()
    if re.search(r"not-for-profit|nonprofit|non-profit|not for profit|ski club", low):
        return "not-for-profit"
    if re.search(r"\bmunicipal\b|town-owned|city-owned|publicly owned", low):
        return "municipal"
    if re.search(r"\bpublic\b", low) and "public transport" not in low and "republic" not in low:
        return "public"
    if re.search(r"\bprivate\b", low):
        return "private"
    if re.search(r"\bunknown\b", low) and re.search(r"owner|operator|private|public", low):
        return "unknown"
    return None


def price_has_currency(text: str) -> bool:
    return bool(_CURRENCY.search(text or ""))


def distance_has_unit(text: str) -> bool:
    return bool(_DISTANCE_UNIT.search(text or ""))


def is_marketing(text: str) -> bool:
    return bool(_MARKETING.search(text or ""))


def _country_mentioned(country: str, text: str) -> bool:
    low = text.lower()
    key = (country or "").strip().lower()
    if not key:
        return True
    if key in low:
        return True
    return any(alias in low for alias in _COUNTRY_ALIASES.get(key, ()))


def country_conflict(text: str, country: str | None, state: str | None = None) -> bool:
    """True when the snippet names some other country and never this resort's country."""
    if not country or _country_mentioned(country, text):
        return False
    low = text.lower()
    state_l = (state or "").strip().lower()
    for other in _COUNTRIES:
        if other == country.strip().lower() or other == state_l:
            continue
        if re.search(rf"\b{re.escape(other)}\b", low):
            return True
    return False


def snippet_entity_decision(
    blob: str,
    name: str,
    *,
    state: str | None = None,
    country: str | None = None,
    aliases: list[str] | None = None,
) -> tuple[bool, str]:
    """Keep a snippet only when it names this resort and stays in its country."""
    if not (blob or "").strip():
        return False, "empty"
    names = [name, *(aliases or [])]
    if not any(mentions_name(blob, candidate) for candidate in names if candidate):
        return False, "name_missing"
    if country_conflict(blob, country, state):
        return False, "country_mismatch"
    return True, "ok"


def _cited_urls(note: dict[str, Any], snippets: list[dict[str, Any]]) -> str:
    by_id = {str(s.get("id")): s for s in snippets}
    return " ".join(
        str((by_id.get(i) or {}).get("url") or "") for i in (note.get("snippet_ids") or [])
    ).lower()


def sanitize_notes(
    notes: list[dict[str, Any]],
    *,
    name: str,
    snippets: list[dict[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
    """Drop notes whose year, ownership, price, distance, pass source, or tone fails."""
    snippets = snippets or []
    kept: list[dict[str, Any]] = []
    errors: list[dict[str, str]] = []
    seen_year = False
    seen_ownership = False
    for note in notes:
        topic = str(note.get("topic") or "")
        text = str(note.get("text") or "")
        if is_marketing(text):
            errors.append({"topic": topic, "reason": "marketing", "text": text[:180]})
            continue
        if _EMPTY_FACT.search(text):
            errors.append({"topic": topic, "reason": "empty_fact", "text": text[:180]})
            continue
        if _ENCYCLOPEDIA.search(text):
            errors.append({"topic": topic, "reason": "encyclopedia", "text": text[:180]})
            continue
        if topic == "year_started":
            year = opening_year(text)
            if year is None:
                errors.append({"topic": topic, "reason": "year_rejected", "text": text[:180]})
                continue
            if seen_year:
                errors.append({"topic": topic, "reason": "duplicate_anchor", "text": text[:180]})
                continue
            note = {**note, "value": year}
            seen_year = True
        elif topic == "public_or_private":
            kind = ownership_kind(text)
            if kind is None:
                errors.append({"topic": topic, "reason": "ownership_rejected", "text": text[:180]})
                continue
            if seen_ownership:
                errors.append({"topic": topic, "reason": "duplicate_anchor", "text": text[:180]})
                continue
            note = {**note, "value": kind}
            seen_ownership = True
        elif topic == "price" or _PRICE_TOPIC.search(text):
            if re.search(r"\d", text) and not price_has_currency(text):
                errors.append({"topic": topic or "price", "reason": "price_missing_currency", "text": text[:180]})
                continue
        elif topic == "access" or (_DISTANCE_TOPIC.search(text) and re.search(r"\d", text)):
            if re.search(r"\d", text) and not distance_has_unit(text):
                errors.append({"topic": topic or "access", "reason": "distance_missing_unit", "text": text[:180]})
                continue
        if topic == "pass":
            urls = _cited_urls(note, snippets)
            if urls and any(host in urls for host in _RESELLER) and not any(host in urls for host in _PASS_OK):
                errors.append({"topic": "pass", "reason": "pass_from_reseller", "text": text[:180]})
                continue
        kept.append(note)
    return kept, errors


def section_for_note(note: dict[str, Any]) -> str:
    topic = str(note.get("topic") or "")
    text = str(note.get("text") or "")
    mapped = {
        "year_started": "history",
        "famous_people": "history",
        "history": "history",
        "setting": "access",
        "access": "access",
        "price": "prices",
        "pass": "passes",
        "lodging": "lodging",
        "town": "town",
        "scene": "scene",
        "review": "scene",
        "who": "who",
        "public_or_private": "who",
        "school": "school",
        "food": "food",
        "season": "season",
        "terrain": "terrain",
    }
    if topic in mapped:
        return mapped[topic]
    if re.search(
        r"\b(?:opened|founded|established|named after|rope tow|ownership)\b",
        text,
        re.IGNORECASE,
    ):
        return "history"
    if re.search(r"ski school|childcare|kids club|lesson", text, re.IGNORECASE):
        return "school"
    if re.search(
        r"\b(?:bar|brewery|apres|après|outlet|access road|pizza|downtown|"
        r"village shops|after skiing)\b",
        text,
        re.IGNORECASE,
    ):
        return "town"
    if re.search(r"restaurant|dining|lunch|food", text, re.IGNORECASE):
        return "food"
    if re.search(r"season|opens in|closes|snowmaking|night ski", text, re.IGNORECASE):
        return "season"
    if re.search(r"lift|gondola|chair|vertical|trail|piste|terrain", text, re.IGNORECASE):
        return "terrain"
    return "other"


def paragraph_budgets(tier: str) -> list[tuple[str, int]]:
    """Per-paragraph character budgets that add up to the middle of layout_goal."""
    key = bedrock.canonical_tier(tier)
    goal = bedrock.copy_goal_for_tier(key)
    target = (goal.characters[0] + goal.characters[1]) // 2
    if key == "small":
        return [("all", target)]
    keys = list(MEDIUM_SECTIONS if key == "medium" else LARGE_SECTIONS)
    keys = keys[: goal.paragraphs[1]]
    each = max(280, target // len(keys))
    return [(name, each) for name in keys]


def assign_sections(notes: list[dict[str, Any]], wanted: list[str]) -> dict[str, list[dict[str, Any]]]:
    buckets: dict[str, list[dict[str, Any]]] = {key: [] for key in wanted}
    fallback = "scene" if "scene" in buckets else (wanted[-1] if wanted else "other")
    for note in notes:
        section = section_for_note(note)
        if section == "terrain" and "lifts" in buckets and re.search(
            r"lift|gondola|chair", str(note.get("text") or ""), re.IGNORECASE
        ):
            section = "lifts"
        if section not in buckets:
            section = fallback
        buckets[section].append(note)
    return buckets


def _norm_num(token: str) -> str:
    return token.replace(",", "").rstrip(".")


def numbers_in(text: str) -> set[str]:
    return {_norm_num(tok) for tok in re.findall(r"\d[\d,.]*", text or "")}


def unsupported_numbers(text: str, notes: list[dict[str, Any]], extra: str = "") -> list[str]:
    allowed = numbers_in(" ".join(str(n.get("text") or "") for n in notes) + " " + extra)
    bad: list[str] = []
    for tok in re.findall(r"\d[\d,.]*", text or ""):
        if _norm_num(tok) not in allowed and tok not in bad:
            bad.append(tok)
    return bad


def distance_contradictions(text: str, notes: list[dict[str, Any]]) -> list[str]:
    note_blob = " ".join(str(n.get("text") or "") for n in notes)
    note_km = {int(n) for n, _u in _KM.findall(note_blob)}
    text_km = {int(n) for n, _u in _KM.findall(text or "")}
    if note_km and text_km and note_km.isdisjoint(text_km):
        return [f"distance mismatch: notes {sorted(note_km)} km vs text {sorted(text_km)} km"]
    return []


def reconcile_distances(text: str, notes: list[dict[str, Any]]) -> str:
    """Replace a lone conflicting kilometre figure with the figure in the notes."""
    note_blob = " ".join(str(n.get("text") or "") for n in notes)
    note_km = [int(n) for n, _u in _KM.findall(note_blob)]
    text_km = [int(n) for n, _u in _KM.findall(text or "")]
    if len(set(note_km)) == 1 and len(set(text_km)) == 1 and set(note_km) != set(text_km):
        return re.sub(
            rf"\b{text_km[0]}\s*(km|kilomet(?:er|re)s?)\b",
            lambda m: f"{note_km[0]} {m.group(1)}",
            text,
            count=1,
            flags=re.IGNORECASE,
        )
    return text


_SENT_SPLIT = re.compile(r"(?<=[.!?])\s+")


def _norm_sentence(text: str) -> str:
    return re.sub(r"\s+", " ", (text or "").strip().lower())


def sentence_list(text: str) -> list[str]:
    out: list[str] = []
    for para in bedrock._paragraphs(text or ""):
        for sentence in _SENT_SPLIT.split(para):
            s = sentence.strip()
            if s:
                out.append(s)
    return out


def duplicate_sentences(text: str) -> list[str]:
    """Later sentences that repeat an earlier one (exact or high token overlap)."""
    seen: list[tuple[str, set[str]]] = []
    dups: list[str] = []
    for sentence in sentence_list(text):
        norm = _norm_sentence(sentence)
        if len(norm) < 24:
            seen.append((norm, set(re.findall(r"[a-z0-9']{3,}", norm))))
            continue
        tokens = set(re.findall(r"[a-z0-9']{3,}", norm))
        is_dup = False
        for prior, prior_tok in seen:
            if norm == prior:
                is_dup = True
                break
            if tokens and prior_tok:
                overlap = len(tokens & prior_tok) / max(len(tokens | prior_tok), 1)
                if overlap >= 0.85 and abs(len(tokens) - len(prior_tok)) <= 4:
                    is_dup = True
                    break
        if is_dup:
            dups.append(sentence)
        seen.append((norm, tokens))
    return dups


def fold_stub_sentences(text: str) -> str:
    """Merge three-to-six-word fragments into the previous sentence. They are not sentences."""
    paras: list[str] = []
    for para in bedrock._paragraphs(text or ""):
        built: list[str] = []
        for sentence in _SENT_SPLIT.split(para):
            s = sentence.strip()
            if not s:
                continue
            n = len(re.findall(r"[A-Za-z0-9']+", s))
            if n <= 6 and built:
                prev = built[-1].rstrip()
                if prev[-1:] in ".!?":
                    prev = prev[:-1]
                add = s
                if add[:1].isupper() and not add.startswith("I "):
                    add = add[:1].lower() + add[1:]
                built[-1] = f"{prev}, {add}"
            else:
                built.append(s)
        if built:
            paras.append(" ".join(built))
    return "\n\n".join(paras) if paras else (text or "")


def even_paragraphs(text: str, tier: str) -> str:
    """Fold a stub paragraph into the one before it so P2/P5 are not three words."""
    paras = list(bedrock._paragraphs(text or ""))
    if len(paras) < 2:
        return text or ""
    min_keep = 2
    out: list[str] = [paras[0]]
    for i, para in enumerate(paras[1:], start=1):
        sents = [s for s in _SENT_SPLIT.split(para) if s.strip()]
        stub = len(sents) < 3 or len(para) < 180
        later = len(paras) - 1 - i
        if stub and len(out) + later >= min_keep:
            out[-1] = out[-1].rstrip() + " " + para.strip()
        else:
            out.append(para)
    return "\n\n".join(out)


def drop_duplicate_sentences(text: str) -> str:
    """Keep the first occurrence of each sentence; drop later duplicates in code, not the prompt."""
    seen: set[str] = set()
    paras: list[str] = []
    changed = False
    for para in bedrock._paragraphs(text or ""):
        kept: list[str] = []
        for sentence in _SENT_SPLIT.split(para):
            s = sentence.strip()
            if not s:
                continue
            norm = _norm_sentence(s)
            if len(norm) >= 24 and norm in seen:
                changed = True
                continue
            tokens = set(re.findall(r"[a-z0-9']{3,}", norm))
            near = False
            if len(norm) >= 24:
                for prior in seen:
                    prior_tok = set(re.findall(r"[a-z0-9']{3,}", prior))
                    if tokens and prior_tok:
                        overlap = len(tokens & prior_tok) / max(len(tokens | prior_tok), 1)
                        if overlap >= 0.85 and abs(len(tokens) - len(prior_tok)) <= 4:
                            near = True
                            break
            if near:
                changed = True
                continue
            seen.add(norm)
            kept.append(s)
        if kept:
            paras.append(" ".join(kept))
        elif para.strip():
            changed = True
    if not changed:
        return text
    return "\n\n".join(paras).strip()


_CATALOG_NOTE = re.compile(
    r"(?:"
    r"\b(?:black friday|govx|flowrider|cabana|photo i\.?d|birth certificate|"
    r"book now|buy online|valid through|no blackout|subject to change|"
    r"sales tax|option \d|press \d)\b|"
    r"\d+\s*%\s*off|save\s+\d+\s*%|"
    r"\(\d{3}\)\s*\d{3}[-.]\d{4}|\b\d{3}[-.]\d{3}[-.]\d{4}\b|"
    r"\d+\s*(?:'|ft)\s*x\s*\d+|"
    r"must be \d+ inches tall"
    r")",
    re.IGNORECASE,
)
_ASIDE_TOPICS = frozenset({"price", "prices", "pass", "passes"})
_ROUNDUP_NOTE = re.compile(
    r"(?:"
    r"keystone state|onthesnow|shopping spree|"
    r"variety,? they say|spice of skiing|"
    r"listed alongside|breed generations of skiers|"
    r"ranked list of top ski resorts|"
    r"comparison table"
    r")",
    re.IGNORECASE,
)


def is_catalog_note(note: dict[str, Any]) -> bool:
    """Rate sheets, deals, roundups, phone trees — harvest them, do not write them."""
    topic = str(note.get("topic") or "").lower()
    if topic in _ASIDE_TOPICS:
        return True
    text = str(note.get("text") or "")
    if _ROUNDUP_NOTE.search(text):
        return True
    return bool(_CATALOG_NOTE.search(text))


def story_notes(notes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Notes the essay may use. Catalog/aside notes stay out of body prose."""
    return [note for note in notes if not is_catalog_note(note)]


def unused_notes(text: str, notes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    low = (text or "").lower()
    unused: list[dict[str, Any]] = []
    for note in story_notes(notes):
        words = [
            w
            for w in re.findall(r"[a-z0-9]+", str(note.get("text") or "").lower())
            if len(w) >= 5
            and w
            not in {
                "resort",
                "mountain",
                "skier",
                "skiers",
                "skiing",
                "trails",
                "vermont",
                "located",
                "offers",
            }
        ]
        if not words:
            continue
        hits = sum(1 for w in words if w in low)
        if hits < max(2, int(0.3 * len(words))):
            unused.append(note)
    return unused


def proper_nouns_missing(sentence: str, allowed_blob: str) -> list[str]:
    allowed = allowed_blob.lower()
    missing: list[str] = []
    for match in _PROPER.findall(sentence or ""):
        if match in _STOP_PROPER or match.lower() in allowed:
            continue
        if all(part.lower() in allowed or part in _STOP_PROPER for part in match.split()):
            continue
        missing.append(match)
    return missing


def drop_foreign_sentences(text: str, notes: list[dict[str, Any]], *, name: str, country: str | None = None, state: str | None = None) -> str:
    """Drop a sentence that names a place or brand absent from the notes."""
    allowed = " ".join(
        [name or "", state or "", country or ""] + [str(n.get("text") or "") for n in notes]
    )
    paras: list[str] = []
    for para in bedrock._paragraphs(text):
        kept: list[str] = []
        for sentence in re.split(r"(?<=[.!?])\s+", para):
            if proper_nouns_missing(sentence, allowed):
                continue
            kept.append(sentence)
        if kept:
            paras.append(" ".join(kept))
    return "\n\n".join(paras)


# First-person travelogue leakage: an invented narrator ("I flew in...",
# "we stayed...", "my last morning..."). A standalone capitalI followed by a
# lowercase word is always a narrator pronoun; highway names like I-81 have
# no space after the I and are safe. we/my/our are matched only with travel
# verbs/nouns so quoted resort copy ("our snowmaking crew") is not dropped.
_NARRATOR = re.compile(
    r"(?<![A-Za-z\-])I\s+[a-z]"
    r"|\bme\b"
    r"|\b(?:we|us)\s+(?:stayed|slept|booked|bought|drove|flew|met|found|took|got|had|have|were|are|can|could|would|will|left|came|went|skied|rode|spent|decided|kept|watched)\b"
    r"|\b(?:my|our)\s+(?:last\s+|first\s+|next\s+|few\s+)?(?:trip|visit|stay|flight|drive|morning|afternoon|evening|week|weekend|friends|family|group|car|tickets?|pass|legs|home(?:\s+mountain)?)\b",
    re.IGNORECASE,
)

# Trail/lift/acre/vertical totals in prose. The page fact block prints
# database (OSM) stats; resort-marketing totals in NOTES contradict them.
_STAT_TOTAL = re.compile(
    r"\b\d[\d,]*\s+(?:trails?|lifts?|acres)\b"
    r"|\b\d[\d,]*\s+of\s+(?:the\s+)?(?:[a-z]+\s+)?acres\b"
    r"|\bvertical\s+(?:drop|feet)\b"
    r"|\b\d[\d,]*\s+feet\s+of\s+vertical\b",
    re.IGNORECASE,
)


def _drop_sentences_matching(text: str, pattern: re.Pattern[str]) -> str:
    paras: list[str] = []
    for para in bedrock._paragraphs(text):
        kept = [
            sentence
            for sentence in re.split(r"(?<=[.!?])\s+", para)
            if not pattern.search(sentence)
        ]
        if kept:
            paras.append(" ".join(kept))
    return "\n\n".join(paras)


def drop_narrator_sentences(text: str) -> str:
    """Delete sentences narrated by an invented first-person visitor."""
    return _drop_sentences_matching(text or "", _NARRATOR)


def drop_stat_sentences(text: str) -> str:
    """Delete sentences stating trail/lift/acre/vertical totals."""
    return _drop_sentences_matching(text or "", _STAT_TOTAL)


def has_narrator_sentences(text: str) -> bool:
    return bool(_NARRATOR.search(text or ""))


def has_stat_sentences(text: str) -> bool:
    return bool(_STAT_TOTAL.search(text or ""))


def length_report(text: str, tier: str) -> dict[str, Any]:
    measured = bedrock.measure_copy(text or "", tier)
    goal = bedrock.copy_goal_for_tier(tier)
    short = bedrock._copy_under_min(measured, goal)
    return {
        **measured,
        "short": short,
        "characters_target": list(goal.characters),
        "paragraphs_target": list(goal.paragraphs),
        "lines_target": list(goal.lines),
        "character_pct": round(100 * measured["characters"] / goal.characters[0], 1) if goal.characters[0] else 0,
    }


def deterministic_critique(
    draft: str,
    notes: list[dict[str, Any]],
    *,
    name: str = "",
    country: str | None = None,
    state: str | None = None,
    tier: str = "small",
) -> dict[str, Any]:
    """Numbers, names, clichés, and contradictions. No model call."""
    allowed = " ".join(
        [name or "", state or "", country or ""] + [str(n.get("text") or "") for n in notes]
    )
    unsupported: list[str] = []
    for tok in unsupported_numbers(draft, notes, f"{name} {state or ''} {country or ''}"):
        unsupported.append(f"number {tok} is not in NOTES")
    for para in bedrock._paragraphs(draft):
        for sentence in re.split(r"(?<=[.!?])\s+", para):
            missing = proper_nouns_missing(sentence, allowed)
            if missing:
                unsupported.append(f"names not in NOTES: {', '.join(missing)}")
            if _MOOD.search(sentence):
                unsupported.append(sentence.strip())
    cliches = [m.group(0) for m in _CLICHE.finditer(draft or "")]
    contradictions = distance_contradictions(draft, notes)
    dups = duplicate_sentences(draft)
    fixes: list[str] = []
    if name and (draft or "").lstrip().lower().startswith(name.lower()):
        fixes.append("The page title is the resort name. Rewrite the opening so it does not start with that name.")
    if has_narrator_sentences(draft or ""):
        fixes.append(
            "Write in third person. Delete first-person visit sentences (trips taken, "
            "stays, conversations, feelings); keep only facts from NOTES."
        )
    if has_stat_sentences(draft or ""):
        fixes.append(
            "Delete trail, lift, acreage, and vertical totals from the prose; "
            "the fact block prints database stats and the two contradict each other."
        )
    if "\u2014" in (draft or "") or "\u2013" in (draft or "") or re.search(
        r"\s-\s[^-].{0,80}?-\s", draft or ""
    ):
        fixes.append("Replace em dashes and spaced hyphen asides with commas, periods, or parentheses.")
    body_for_price = re.sub(
        r"Tickets and passes\s*\(as of [^)]+\).*\Z",
        "",
        draft or "",
        flags=re.IGNORECASE | re.DOTALL,
    )
    if re.search(r"\$\s?\d", body_for_price) and "Tickets and passes" not in (draft or ""):
        fixes.append(
            "Move day-ticket prices out of the body into a short Tickets and passes note with an as-of date."
        )
    for item in contradictions:
        fixes.append(f"Fix contradiction using NOTES only: {item}")
    if dups:
        fixes.append("Delete repeated sentences; say each fact once.")
    for claim in unsupported:
        if claim.startswith("names"):
            fixes.append(f"Delete the sentence that introduces {claim}.")
    unused = unused_notes(draft, notes)
    report = length_report(draft, tier)
    return {
        "checker": "deterministic",
        "unsupported": unsupported,
        "cliches": cliches,
        "contradictions": contradictions,
        "duplicate_sentences": dups,
        "fixes": fixes,
        "unused_notes": [n.get("text") for n in unused],
        "length": report,
    }


def note_chars(notes: list[dict[str, Any]]) -> int:
    """Characters of note text the writer can actually draw on."""
    return sum(len(str(note.get("text") or "").strip()) for note in notes)


def note_char_target(tier: str) -> int:
    """Twice the upper print size. Search keeps going until the notes reach it.

    The printed page stays on the plate. The extra notes are the pile the writer chooses from.
    """
    return int(bedrock.copy_goal_for_tier(tier).characters[1]) * 2


def short_reason_for(text: str, notes: list[dict[str, Any]], tier: str) -> str | None:
    report = length_report(text, tier)
    if not report["short"]:
        return None
    if unused_notes(text, notes):
        return "writer_underused_notes"
    return "facts_exhausted"
