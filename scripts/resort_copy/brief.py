"""Turn the sticky pile into a page brief and a typed fact card."""
from __future__ import annotations

import hashlib
import re
from typing import Any

from .filters import _host, _point_text, pass_url_trusted, resort_passes
from .key_points import _KEY_POINT_FIELDS, _YES_NO_FIELDS
from .validators import note_chars, opening_year, section_for_note


_FILLER = re.compile(
    r"no specific (?:information|details)|not provided in the indexed|"
    r"top destination|unforgettable|world-class|"
    r"vegetation types?|average snowiest",
    re.IGNORECASE,
)
_DB_STATS = re.compile(
    r"[^.]*\b(?:vertical drop|summit(?: elevation)?|acres? of (?:skiable )?terrain|"
    r"\d+\s+(?:trails?|lifts?|acres))\b[^.]*\.?",
    re.IGNORECASE,
)
_GENERIC = re.compile(
    r"\b(?:resort|mountain|ski|area|vermont|trail|skier|skiing|lodge|hotel)\b",
    re.IGNORECASE,
)


BRIEF_SECTIONS = (
    "history",
    "access",
    "town",
    "who",
    "school",
    "lodging",
    "food",
    "prices",
    "passes",
    "season",
    "scene",
    "terrain",
)


def is_filler_note(note: dict[str, Any]) -> bool:
    text = str(note.get("text") or "").strip()
    topic = str(note.get("topic") or "")
    if topic in {"pass", "price"}:
        return False
    if len(text) < 40:
        return True
    if _FILLER.search(text):
        return True
    if text.lower().startswith("yes, ") and len(text) < 80:
        return True
    return False


def _strip_db_stats(text: str) -> str:
    cleaned = _DB_STATS.sub("", text)
    cleaned = re.sub(r"\s{2,}", " ", cleaned).strip()
    return cleaned or text


def usable_notes(notes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    kept: list[dict[str, Any]] = []
    seen: set[str] = set()
    for note in notes:
        if is_filler_note(note):
            continue
        text = _strip_db_stats(str(note.get("text") or "").strip())
        key = re.sub(r"[^a-z0-9]+", " ", text.lower())[:120]
        if key in seen:
            continue
        seen.add(key)
        kept.append({**note, "text": text})
    return kept


def usable_note_chars(notes: list[dict[str, Any]]) -> int:
    return note_chars(usable_notes(notes))


def compact_key_points(points: dict[str, Any]) -> dict[str, Any]:
    """Short typed cells for the facts table. Paragraphs do not belong here."""
    out = dict(points or {})
    official = _host(_point_text(out.get("website")))
    year_raw = _point_text(out.get("year_started"))
    year = opening_year(year_raw)
    if year:
        out["year_started"] = _keep_meta(out.get("year_started"), str(year))
    status = _point_text(out.get("operator_status"))
    kind = _status_kind(status)
    if kind:
        out["operator_status"] = _keep_meta(out.get("operator_status"), kind)
    drive = _point_text(out.get("drive"))
    drive_short = _first_match(
        drive,
        r"[^.]*\d+\s*(?:minute|min|km|mile)s?[^.]*\.",
    )
    if drive_short:
        out["drive"] = _keep_meta(out.get("drive"), drive_short.strip())
    famous = _point_text(out.get("famous_for"))
    if famous and len(famous) > 140:
        first = famous.split(".")[0].strip()
        out["famous_for"] = _keep_meta(out.get("famous_for"), first[:140] if first else None)
    lodge = _point_text(out.get("on_hill_lodge"))
    if lodge and len(lodge) > 160:
        first = lodge.split(".")[0].strip()
        out["on_hill_lodge"] = _keep_meta(out.get("on_hill_lodge"), first[:160] if first else None)
    terrain = _point_text(out.get("terrain"))
    blob = " ".join(_point_text(out.get(field)) for field in ("terrain", "famous_for") if out.get(field))
    kinds = [k for k in ("expert", "powder", "intermediate", "beginner") if re.search(rf"\b{k}", blob, re.I)]
    if len(kinds) != 1:
        out["terrain"] = None
    elif terrain and "beginner" in terrain and "expert" in blob.lower():
        out["terrain"] = None
    products: list[dict[str, Any]] = []
    for item in out.get("pass_products") or []:
        if not isinstance(item, dict):
            continue
        name = str(item.get("value") or "").strip()
        urls = [str(u) for u in (item.get("sources") or []) if u]
        if name and any(pass_url_trusted(url, official, name) for url in urls):
            products.append(item)
    out["pass_products"] = products
    if products and not _point_text(out.get("pass_affiliation")):
        out["pass_affiliation"] = products[0]
    elif products:
        aff = _point_text(out.get("pass_affiliation"))
        if aff and not any(pass_url_trusted(u, official, aff) for u in (out.get("pass_affiliation") or {}).get("sources") or []):
            out["pass_affiliation"] = products[0]
    for field in _KEY_POINT_FIELDS:
        if field in _YES_NO_FIELDS:
            continue
        value = _point_text(out.get(field))
        if value and len(value) > 220:
            out[field] = _keep_meta(out.get(field), value.split(".")[0].strip()[:180] or None)
    return out


def _keep_meta(raw: Any, value: str | None) -> Any:
    if value is None:
        return None
    if isinstance(raw, dict):
        return {**raw, "value": value}
    return {"value": value}


def _status_kind(text: str) -> str | None:
    low = (text or "").lower()
    if re.search(r"not-for-profit|nonprofit", low):
        return "not-for-profit"
    if re.search(r"\bclub\b", low):
        return "club"
    if re.search(r"\bmunicipal\b", low):
        return "municipal"
    if re.search(r"\bprivate\b", low):
        return "private"
    if re.search(r"\bpublic\b", low):
        return "public"
    return None


def _first_match(text: str, pattern: str) -> str:
    match = re.search(pattern, text or "", re.IGNORECASE)
    return match.group(0) if match else ""


def overlay_pass_labels(winter_sports_id: str | None) -> list[str]:
    """Mega-pass names from the operator-list merge, not from per-resort search."""
    if not winter_sports_id:
        return []
    from .pass_chips import PASS_COLUMNS, PASS_LABELS
    from .pass_lists import load_chip_overlay

    item = load_chip_overlay().get(str(winter_sports_id).strip()) or {}
    return [PASS_LABELS[key] for key in PASS_COLUMNS if item.get(key) is True]


def inject_fact_notes(
    notes: list[dict[str, Any]],
    key_points: dict[str, Any],
    *,
    winter_sports_id: str | None = None,
) -> list[dict[str, Any]]:
    """Put typed table facts into the page pile so the writer can use them."""
    out = list(notes)
    roster_passes = overlay_pass_labels(winter_sports_id)
    # Operator destination lists beat a stray Indy news hit (Okemo is Epic, not Indy).
    if roster_passes:
        allowed = {p.lower() for p in roster_passes}
        cleaned: list[dict[str, Any]] = []
        for note in out:
            text = str(note.get("text") or "")
            brands = {m.group(0).lower() for m in re.finditer(r"\b(?:indy|epic|ikon)\b", text, re.I)}
            if brands and not (brands & allowed):
                continue
            cleaned.append(note)
        out = cleaned
        key_points["pass_affiliation"] = {
            "value": ", ".join(roster_passes),
            "snippet_ids": [],
            "sources": ["pass_roster_overlay"],
        }
        key_points["pass_products"] = [
            {"value": label, "snippet_ids": [], "sources": ["pass_roster_overlay"]}
            for label in roster_passes
        ]
    blob = " ".join(str(n.get("text") or "") for n in out).lower()
    passes = roster_passes or resort_passes(key_points, out)
    if passes and not re.search(r"\bikon\b|\bepic\b|\bindy\b|mountain collective", blob):
        ids: list[str] = []
        aff = key_points.get("pass_affiliation")
        if isinstance(aff, dict):
            ids = [str(x) for x in (aff.get("snippet_ids") or []) if x]
        if not ids:
            for product in key_points.get("pass_products") or []:
                if isinstance(product, dict) and product.get("snippet_ids"):
                    ids = [str(x) for x in product["snippet_ids"] if x]
                    break
        out.append(
            {
                "topic": "pass",
                "text": f"This resort is on the {', '.join(passes)} pass.",
                "snippet_ids": ids,
            }
        )
    from .filters import price_band_generality, resort_price

    band, _ = resort_price(key_points, out)
    generality = price_band_generality(band)
    if generality and generality.lower() not in blob and "day ticket" not in blob:
        out.append(
            {
                "topic": "price",
                "text": f"Typical day tickets are {generality}.",
                "snippet_ids": [],
            }
        )
    return out


def page_brief(
    notes: list[dict[str, Any]],
    *,
    name: str = "",
    key_points: dict[str, Any] | None = None,
    winter_sports_id: str | None = None,
) -> str:
    """Plain sectioned material for outline + writer. No JSON, no snippet ids."""
    writing = usable_notes(notes)
    buckets: dict[str, list[str]] = {key: [] for key in BRIEF_SECTIONS}
    for note in writing:
        section = section_for_note(note)
        if section == "other":
            section = "scene"
        if section not in buckets:
            buckets.setdefault(section, [])
        text = str(note.get("text") or "").strip()
        if text and text not in buckets[section]:
            buckets[section].append(text)
    passes = overlay_pass_labels(winter_sports_id) or resort_passes(key_points or {}, notes)
    if passes and not buckets.get("passes"):
        buckets["passes"] = [f"This resort is on the {', '.join(passes)} pass."]
    lines = [f"Resort: {name}".strip()] if name else []
    for section in BRIEF_SECTIONS:
        items = buckets.get(section) or []
        if not items:
            continue
        lines.append(f"[{section}]")
        for item in items:
            lines.append(item)
        lines.append("")
    return "\n".join(lines).strip()


# Fixed 5-part atlas article. Night riding folds into terrain when the brief has it.
# Day-ticket prices and pass products are NOT prose beats.
STORY_PARTS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("overview", "Overview: what kind of hill this is and who it suits", ("who",)),
    ("history", "History: how and when the place started", ("history",)),
    ("terrain", "Terrain: how the mountain skis, parks, lessons, and night riding when present", ("terrain", "school", "scene")),
    ("access", "Access and parking: drive, bus, airport, reservations", ("access",)),
    ("stay", "Stay and scene: lodging, food, and the base after skiing", ("lodging", "food", "town", "season")),
)

# Older name used by tests/imports.
NARRATIVE_BEATS = STORY_PARTS

# Page forms (v2). Variety comes from form and material selection, not from an
# invented first-person narrator. The form is chosen from the strongest brief
# sections (page_form_for_brief); without a brief, visitor_angle rotates forms
# deterministically by resort id so pages still differ from each other.
PAGE_FORMS: dict[str, dict[str, str]] = {
    "history_led": {
        "label": "history-led page",
        "brief": (
            "Open with how the place started and who has run it since. "
            "Then describe the terrain as it is now, then access and stay."
        ),
    },
    "terrain_led": {
        "label": "terrain-led page",
        "brief": (
            "Open with what the skiing is actually like: character, snow, "
            "what is deliberately absent as well as what is present. "
            "Then history in brief, access, and stay."
        ),
    },
    "practical_led": {
        "label": "getting-there-and-buying-led page",
        "brief": (
            "Open with the practical decisions: how to arrive, how tickets "
            "and passes actually work here, parking and reservations. "
            "Then terrain, history, and stay."
        ),
    },
    "stay_led": {
        "label": "town-and-stay-led page",
        "brief": (
            "Open with the town, lodging, and food that frame the ski trip. "
            "Then terrain, history, and access."
        ),
    },
    "overview_led": {
        "label": "overview-led page",
        "brief": (
            "Open with what kind of hill this is and who it suits, then "
            "history, terrain, access, and stay, as far as NOTES support each."
        ),
    },
    "essentials": {
        "label": "short essentials page",
        "brief": (
            "NOTES are thin. Write only the essentials NOTES support, in two "
            "or three short paragraphs. A short grounded page is correct; "
            "do not invent material to complete a template."
        ),
    },
}

# First beat part per form; remaining parts follow in this order when NOTES
# support them. Unfilled parts are skipped by default_visitor_beats.
FORM_ORDER: dict[str, tuple[str, ...]] = {
    "history_led": ("history", "overview", "terrain", "access", "stay"),
    "terrain_led": ("terrain", "overview", "history", "access", "stay"),
    "practical_led": ("access", "overview", "terrain", "history", "stay"),
    "stay_led": ("stay", "terrain", "overview", "history", "access"),
    "overview_led": ("overview", "history", "terrain", "access", "stay"),
    "essentials": ("overview", "terrain", "access", "stay", "history"),
}

_FORM_POOLS: dict[str, tuple[str, ...]] = {
    "small": ("overview_led", "terrain_led", "practical_led"),
    "medium": ("history_led", "terrain_led", "stay_led"),
    "large": ("terrain_led", "practical_led", "history_led"),
}

_ESSENTIALS_MAX_CHARS = 1800


def form_angle(form_id: str) -> dict[str, str]:
    form = PAGE_FORMS.get(form_id) or PAGE_FORMS["overview_led"]
    return {"id": form_id if form_id in PAGE_FORMS else "overview_led", **form}


def page_form_for_brief(brief: str) -> str:
    """Pick the page form from the strongest brief sections. Deterministic."""
    sections = brief_sections(brief)

    def chars(keys: tuple[str, ...]) -> int:
        return sum(len(str(x)) for k in keys for x in sections.get(k, []))

    total = chars(BRIEF_SECTIONS)
    if total < _ESSENTIALS_MAX_CHARS:
        return "essentials"
    scores = {
        "history_led": chars(("history",)),
        "terrain_led": chars(("terrain", "school", "scene")),
        "practical_led": chars(("access", "prices", "passes", "season")),
        "stay_led": chars(("lodging", "food", "town")),
    }
    best = max(scores, key=lambda fid: scores[fid])
    if scores[best] < 0.22 * total:
        return "overview_led"
    return best


def _form_from(pool: tuple[str, ...], seed: str) -> str:
    digest = hashlib.sha1(seed.encode("utf-8")).hexdigest()
    return pool[int(digest[:8], 16) % len(pool)]


def visitor_angle(
    tier: str,
    winter_sports_id: str | None = None,
    resort_label: str = "",
    brief: str | None = None,
) -> dict[str, str]:
    """Page form for this resort.

    With a brief, the form follows the strongest sections in NOTES
    (page_form_for_brief). Without one, forms rotate deterministically by
    resort id per tier, preserving page-to-page variety. The returned dict
    keeps the old {id, label, brief} shape, but the brief is third-person
    form guidance, not a first-person persona to impersonate.
    """
    from .config import _tier_key

    if brief:
        return form_angle(page_form_for_brief(brief))
    key = _tier_key(tier)
    pool = _FORM_POOLS.get(key) or _FORM_POOLS["small"]
    seed = str(winter_sports_id or "").strip() or str(resort_label or "").strip() or key
    return form_angle(_form_from(pool, seed))


# Back-compat name used by older tests/imports.
VISITOR_BEATS: tuple[tuple[str, str], ...] = tuple((key, line) for key, line, _sources in NARRATIVE_BEATS)


def brief_sections(brief: str) -> dict[str, list[str]]:
    """Parse PAGE BRIEF `[section]` blocks into lists of sentences."""
    buckets: dict[str, list[str]] = {}
    current = ""
    for line in (brief or "").splitlines():
        raw = line.strip()
        if raw.startswith("[") and raw.endswith("]") and len(raw) > 2:
            current = raw[1:-1].strip().lower()
            buckets.setdefault(current, [])
            continue
        if current and raw:
            buckets[current].append(raw)
    return buckets


def default_visitor_beats(
    brief: str,
    beat_cap: int,
    *,
    angle: dict[str, str] | None = None,
) -> list[str]:
    """Deterministic outline in PAGE FORM order.

    Only parts with brief sections are included (overview always is), so thin
    NOTES yield fewer beats instead of a forced five-part template.
    """
    sections = brief_sections(brief)
    by_key = {key: (line, sources) for key, line, sources in STORY_PARTS}
    form_id = (angle or {}).get("id") or "overview_led"
    order = FORM_ORDER.get(form_id) or FORM_ORDER["overview_led"]
    beats: list[str] = []
    overview_line = by_key["overview"][0]
    for key in order:
        line, sources = by_key[key]
        filled = any(sections.get(src) for src in sources)
        if not filled and key != "overview":
            continue
        beats.append(line)
        if len(beats) >= beat_cap:
            break
    if not beats:
        beats = [line for _key, line, _src in STORY_PARTS[: max(1, beat_cap)]]
    if overview_line not in beats:
        beats = [overview_line, *beats]
    if form_id == "essentials":
        beat_cap = min(beat_cap, 3)
    return beats[:beat_cap]


_NIGHT_LINE = re.compile(
    r"\bnight\b|\blit\b|lights?\b|after dark|under the lights|twilight",
    re.IGNORECASE,
)


def _narrative_sources_for_beat(beat: str) -> tuple[str, tuple[str, ...]]:
    beat_l = (beat or "").strip().lower()
    for key, line, sources in NARRATIVE_BEATS:
        if beat_l == key or beat_l == line.lower():
            return key, sources
        if key.replace("_", " ") in beat_l or key in beat_l.split():
            return key, sources
    fuzzy: tuple[tuple[str, tuple[str, ...]], ...] = (
        ("overview", ("overview", "what kind of hill", "who it suit", "who thrives", "who the hill", "families")),
        ("history", ("histor", "when the place started", "founded", "opened in", "how and when", "rope tow")),
        ("terrain", ("terrain", "how the mountain", "linked hill", "day on snow", "park", "lesson")),
        ("night_riding", ("night rid", "night ski", "lit trail", "after dark")),
        ("access", ("access", "parking", "from town", "from the airport", "drive from", "shuttle", "bus")),
        ("stay", ("where to stay", "lodging", "hotel", "lodge", "condo", "where people eat", "cafeteria", "stay")),
        ("lodging", ("where to stay", "lodging", "hotel", "lodge", "condo", "where people eat", "cafeteria")),
        ("season", ("season run", "opens and close", "snowmaking")),
    )
    for key, needles in fuzzy:
        if any(n in beat_l for n in needles):
            mapped = "stay" if key in {"lodging", "season"} else key
            for cand_key, _line, sources in STORY_PARTS:
                if cand_key == mapped or cand_key == key:
                    return cand_key, sources
    return "", ()


def blocks_for_beat(beat: str, brief: str, notes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Brief sentences (as notes) that belong under this outline beat."""
    sections = brief_sections(brief)
    beat_l = (beat or "").strip().lower()
    matched_key, sources = _narrative_sources_for_beat(beat)
    texts: list[str] = []
    for src in sources:
        texts.extend(sections.get(src) or [])
    # Parks and daytime scene lines ride with terrain; night-only lines stay on night_riding.
    if matched_key == "terrain":
        extra_scene: list[str] = []
        for line in sections.get("scene") or []:
            extra_scene.append(line)
        texts.extend(extra_scene)
    if matched_key == "night_riding":
        texts = [line for line in texts if _NIGHT_LINE.search(line)]
    if not texts:
        words = [w for w in re.findall(r"[a-z0-9]+", beat_l) if len(w) >= 5]
        for key, items in sections.items():
            blob = " ".join(items).lower()
            if words and sum(1 for w in words if w in blob or w in key) >= max(1, len(words) // 3):
                texts.extend(items)
    if not texts:
        for note in notes:
            blob = str(note.get("text") or "").lower()
            if beat_l and any(part in blob for part in beat_l.split() if len(part) >= 5):
                return [note]
    seen: set[str] = set()
    out: list[dict[str, Any]] = []
    for text in texts:
        if text in seen:
            continue
        seen.add(text)
        out.append({"topic": matched_key or "scene", "text": text})
    return out


def writing_notes(notes: list[dict[str, Any]], key_points: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    pile = inject_fact_notes(usable_notes(notes), key_points or {})
    for note in pile:
        topic = str(note.get("topic") or "")
        if topic in {"year_started", "famous_people"}:
            note["topic"] = "history"
        elif topic == "setting":
            note["topic"] = "access"
        elif topic == "public_or_private":
            note["topic"] = "who"
    return pile
