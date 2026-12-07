"""Grounded outside-party sanity checks: geo + pass roster vs notes/draft/facts.

Unlike the notes-only critic, this pass uses atlas location and operator
destination lists as ground truth. Bad research (Lake Erie in Vermont, false
Indy) is dropped or flagged before it reaches the writer or the fact table.
"""
from __future__ import annotations

import math
import re
from typing import Any

from .brief import overlay_pass_labels


# Landmarks that must not appear as local drive/access for far-away regions.
# Coordinates are approximate centroids (lat, lon).
_LANDMARKS: dict[str, tuple[float, float]] = {
    "lake erie": (42.2, -81.2),
    "lake ontario": (43.7, -77.9),
    "lake michigan": (44.0, -87.0),
    "lake superior": (47.7, -87.5),
    "lake huron": (44.8, -82.4),
}

# When we lack resort coordinates, keep Great Lakes out of these states entirely.
_GREAT_LAKES_OFF_STATES = frozenset(
    {
        "vermont",
        "new hampshire",
        "maine",
        "massachusetts",
        "rhode island",
        "connecticut",
        "new jersey",
    }
)

_PASS_BRAND = re.compile(r"\b(indy|epic|ikon|mountain collective)\b", re.IGNORECASE)
_LOCATED_IN = re.compile(
    r"\b(?:(?:is|are)\s+)?(?:located|situated|based)\s+in\s+([A-Z][A-Za-z .'-]{2,40})"
    r"|\b(?:is|are)\s+in\s+([A-Z][A-Za-z .'-]{2,40})",
    re.IGNORECASE,
)
_PICO_KILLINGTON_BOILERPLATE = re.compile(
    r"killington but operates as a separate resort|with a killington lift tic",
    re.IGNORECASE,
)
_INDY_NEWS = re.compile(r"indy-pass-adds-four-more-resorts", re.IGNORECASE)
_US_STATES = {
    "alabama", "alaska", "arizona", "arkansas", "california", "colorado", "connecticut",
    "delaware", "florida", "georgia", "hawaii", "idaho", "illinois", "indiana", "iowa",
    "kansas", "kentucky", "louisiana", "maine", "maryland", "massachusetts", "michigan",
    "minnesota", "mississippi", "missouri", "montana", "nebraska", "nevada",
    "new hampshire", "new jersey", "new mexico", "new york", "north carolina",
    "north dakota", "ohio", "oklahoma", "oregon", "pennsylvania", "rhode island",
    "south carolina", "south dakota", "tennessee", "texas", "utah", "vermont",
    "virginia", "washington", "west virginia", "wisconsin", "wyoming",
}
_COUNTRY_ALIASES = {
    "united states": "united states of america",
    "usa": "united states of america",
    "u.s.": "united states of america",
    "u.s.a.": "united states of america",
    "us": "united states of america",
}


def _norm_place(text: str) -> str:
    low = re.sub(r"\s+", " ", (text or "").strip().lower())
    return _COUNTRY_ALIASES.get(low, low)


def _haversine_km(a: tuple[float, float], b: tuple[float, float]) -> float:
    lat1, lon1 = map(math.radians, a)
    lat2, lon2 = map(math.radians, b)
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    h = math.sin(dlat / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
    return 6371.0 * 2 * math.asin(math.sqrt(h))


def ground_truth_card(
    *,
    name: str = "",
    state: str | None = None,
    country: str | None = None,
    winter_sports_id: str | None = None,
    latitude: float | None = None,
    longitude: float | None = None,
) -> dict[str, Any]:
    """Compact atlas facts the outside critic may trust."""
    passes = overlay_pass_labels(winter_sports_id)
    return {
        "name": (name or "").strip(),
        "state": (state or "").strip(),
        "country": (country or "").strip(),
        "winter_sports_id": str(winter_sports_id or "").strip(),
        "passes": passes,
        "latitude": latitude,
        "longitude": longitude,
    }


def _resort_coords(card: dict[str, Any]) -> tuple[float, float] | None:
    lat, lon = card.get("latitude"), card.get("longitude")
    try:
        if lat is None or lon is None:
            return None
        return float(lat), float(lon)
    except (TypeError, ValueError):
        return None


def geo_conflicts(text: str, card: dict[str, Any]) -> list[str]:
    """Why this text cannot be local access/drive copy for this resort."""
    reasons: list[str] = []
    low = (text or "").lower()
    state = _norm_place(str(card.get("state") or ""))
    country = _norm_place(str(card.get("country") or ""))
    name = _norm_place(str(card.get("name") or ""))
    coords = _resort_coords(card)

    for landmark, point in _LANDMARKS.items():
        if landmark not in low:
            continue
        if coords is not None:
            km = _haversine_km(coords, point)
            if km > 250:
                reasons.append(f"{landmark.title()} is ~{int(km)} km away; not local access for {card.get('name') or 'this resort'}")
        elif state in _GREAT_LAKES_OFF_STATES and landmark.startswith("lake "):
            reasons.append(f"{landmark.title()} is not near {card.get('state')}")

    # "located in <wrong state/country>"
    for match in _LOCATED_IN.finditer(text or ""):
        raw_place = next((g for g in match.groups() if g), "")
        place = _norm_place(raw_place)
        if not place:
            continue
        # Allow the resort's own state/country and substrings of the resort name.
        if state and (place == state or state in place or place in state):
            continue
        if country and (place == country or country in place or place in country):
            continue
        if name and place in name:
            continue
        mentioned_states = sorted(
            s for s in _US_STATES if re.search(rf"\b{re.escape(s)}\b", place) and s != state
        )
        if mentioned_states and state:
            reasons.append(
                f"claims location in {mentioned_states[0].title()} but atlas state is {card.get('state')}"
            )
        elif place in _US_STATES and state and place != state:
            reasons.append(f"claims location in {raw_place.strip()} but atlas state is {card.get('state')}")
        if place in {"quebec", "québec", "ontario", "british columbia", "alberta"} and country.startswith(
            "united states"
        ):
            reasons.append(
                f"claims Canadian province {raw_place.strip()} but atlas country is {card.get('country')}"
            )

    # Pico/Killington ownership boilerplate pasted onto every Vermont hill.
    if _PICO_KILLINGTON_BOILERPLATE.search(text or ""):
        if "killington" not in name and "pico" not in name:
            reasons.append("Killington/Pico ownership boilerplate does not apply to this resort")

    return reasons


def pass_conflicts(text: str, card: dict[str, Any]) -> list[str]:
    """False mega-pass brands when the operator roster already answered."""
    roster = [str(p).lower() for p in (card.get("passes") or [])]
    if not roster:
        return []
    allowed = set(roster)
    # Mountain Collective often abbreviated.
    if "mountain collective" in allowed:
        allowed.add("collective")
    brands = {m.group(1).lower() for m in _PASS_BRAND.finditer(text or "")}
    bad = sorted(brands - allowed)
    if not bad:
        return []
    return [
        f"pass brand(s) {', '.join(bad)} conflict with roster {', '.join(card.get('passes') or [])}"
    ]


def note_is_contaminated(note: dict[str, Any] | str, card: dict[str, Any]) -> list[str]:
    text = str(note.get("text") if isinstance(note, dict) else note or "")
    sources = []
    if isinstance(note, dict):
        for key in ("sources", "source_urls", "url"):
            val = note.get(key)
            if isinstance(val, list):
                sources.extend(str(x) for x in val)
            elif val:
                sources.append(str(val))
    blob = text + " " + " ".join(sources)
    reasons = geo_conflicts(text, card) + pass_conflicts(text, card)
    if _INDY_NEWS.search(blob) and "indy" not in {p.lower() for p in (card.get("passes") or [])}:
        reasons.append("Indy news article is not evidence for this resort's local facts")
    return reasons


def scrub_key_points(
    key_points: dict[str, Any],
    card: dict[str, Any],
    *,
    official_host: str = "",
) -> list[str]:
    """Clear owner/drive/pass fields that fail grounded checks. Mutates key_points."""
    from .filters import is_program_or_race_price, profile_source_allowed

    dropped: list[str] = []
    roster = list(card.get("passes") or [])

    def clear_field(field: str, reason: str) -> None:
        if field in key_points and key_points.get(field):
            key_points.pop(field, None)
            dropped.append(f"{field}: {reason}")

    def point_text(point: Any) -> str:
        if isinstance(point, dict):
            return str(point.get("value") or point.get("text") or "")
        return str(point or "")

    def point_urls(point: Any) -> list[str]:
        if not isinstance(point, dict):
            return []
        return [str(u) for u in (point.get("sources") or []) if u]

    for field in ("owner", "drive", "access", "setting"):
        point = key_points.get(field)
        text = point_text(point)
        if not text:
            continue
        reasons = geo_conflicts(text, card) + pass_conflicts(text, card)
        if field in {"owner", "drive"} and not profile_source_allowed(
            point_urls(point), official_host=official_host
        ):
            reasons.append("source is not official site or Wikipedia")
        if _PICO_KILLINGTON_BOILERPLATE.search(text) and "killington" not in _norm_place(
            str(card.get("name") or "")
        ) and "pico" not in _norm_place(str(card.get("name") or "")):
            reasons.append("Killington/Pico ownership boilerplate")
        if reasons:
            clear_field(field, reasons[0])

    for field in ("lift_ticket", "weekend_ticket", "night_ticket", "season_pass"):
        point = key_points.get(field)
        text = point_text(point)
        if text and is_program_or_race_price(text):
            clear_field(field, "race/program price is not a public day or season rate")

    if roster:
        key_points["pass_affiliation"] = {
            "value": ", ".join(roster),
            "snippet_ids": [],
            "sources": ["pass_roster_overlay"],
        }
        key_points["pass_products"] = [
            {"value": label, "snippet_ids": [], "sources": ["pass_roster_overlay"]}
            for label in roster
        ]
    return dropped


def scrub_notes(
    notes: list[dict[str, Any]],
    card: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[str]]:
    """Drop contaminated research notes. Returns kept notes + drop reasons."""
    kept: list[dict[str, Any]] = []
    dropped: list[str] = []
    for note in notes:
        reasons = note_is_contaminated(note, card)
        if reasons:
            text = str(note.get("text") or "")[:80]
            dropped.append(f"drop note ({reasons[0]}): {text}")
            continue
        kept.append(note)
    return kept, dropped


def grounded_critique(
    draft: str,
    card: dict[str, Any],
) -> dict[str, Any]:
    """Outside-party draft critique against atlas location + pass roster."""
    unsupported: list[str] = []
    fixes: list[str] = []
    for para in re.split(r"\n+", draft or ""):
        for sentence in re.split(r"(?<=[.!?])\s+", para):
            sentence = sentence.strip()
            if not sentence:
                continue
            reasons = geo_conflicts(sentence, card) + pass_conflicts(sentence, card)
            if not reasons:
                continue
            unsupported.append(sentence)
            fixes.append(f"Delete or rewrite (ground truth): {reasons[0]}")
    return {
        "checker": "grounded",
        "ground_truth": {
            "name": card.get("name"),
            "state": card.get("state"),
            "country": card.get("country"),
            "passes": list(card.get("passes") or []),
        },
        "unsupported": unsupported,
        "fixes": fixes,
    }


def apply_grounded_sanity(
    *,
    notes: list[dict[str, Any]],
    key_points: dict[str, Any],
    name: str = "",
    state: str | None = None,
    country: str | None = None,
    winter_sports_id: str | None = None,
    latitude: float | None = None,
    longitude: float | None = None,
    official_host: str = "",
) -> tuple[list[dict[str, Any]], dict[str, Any], dict[str, Any]]:
    """Scrub notes + key_points. Returns notes, key_points, sanity report."""
    from .filters import _host, _point_text

    card = ground_truth_card(
        name=name,
        state=state,
        country=country,
        winter_sports_id=winter_sports_id,
        latitude=latitude,
        longitude=longitude,
    )
    host = official_host or _host(_point_text(key_points.get("website")) or "")
    cleaned_notes, dropped_notes = scrub_notes(notes, card)
    dropped_fields = scrub_key_points(key_points, card, official_host=host)
    report = {
        "checker": "grounded",
        "ground_truth": card,
        "dropped_notes": dropped_notes,
        "dropped_fields": dropped_fields,
    }
    return cleaned_notes, key_points, report


_KP_TO_FACT_CLEAR = {
    "owner": ("owner",),
    "drive": ("drive",),
    "lift_ticket": ("lift_ticket_raw", "lift_ticket_amount", "lift_ticket_usd", "lift_ticket_currency"),
    "weekend_ticket": ("weekend_ticket_raw",),
    "night_ticket": ("night_ticket_raw",),
    "season_pass": ("season_pass_raw",),
}

# Exact dollar fields are harvest-only; publish always REMOVEs them so facts stay evergreen.
_EVERGREEN_PRICE_CLEARS = (
    "lift_ticket_raw",
    "weekend_ticket_raw",
    "night_ticket_raw",
    "season_pass_raw",
    "lift_ticket_amount",
    "lift_ticket_usd",
    "lift_ticket_currency",
)


def _clear_fields_from_sanity(
    report: dict[str, Any],
    filters: dict[str, Any],
    *,
    notes: list[dict[str, Any]] | None = None,
) -> list[str]:
    """Map scrubbed key-point names to Dynamo fact columns that should be REMOVEd."""
    from .filters import is_program_or_race_price

    clears: list[str] = []
    for item in report.get("dropped_fields") or []:
        field = str(item).split(":", 1)[0].strip()
        for column in _KP_TO_FACT_CLEAR.get(field, (field,)):
            if column not in clears:
                clears.append(column)
    for column in _EVERGREEN_PRICE_CLEARS:
        if column not in clears:
            clears.append(column)
    # Race/program lines in notes (never promoted to key_points) still left a stale $$$ band.
    had_race_note = any(
        is_program_or_race_price(str(note.get("text") or "")) for note in (notes or []) if isinstance(note, dict)
    )
    if filters.get("price_band") is None and had_race_note and "price_band" not in clears:
        clears.append("price_band")
    return clears


def scrub_publish_row(row: dict[str, Any]) -> dict[str, Any]:
    """Mutate one jsonl row before Dynamo publish: geo/pass/price/source scrub + filter rebuild."""
    from .filters import filter_row
    from .pass_chips import PASS_COLUMNS, PASS_LABELS, reload_catalog
    from .pass_lists import apply_overlay

    reload_catalog()
    if row.get("pageKind") in {"state", "country"} or row.get("kind") == "region_overview":
        return row

    label = str(row.get("resort_label") or "")
    parts = [p.strip() for p in label.split(",") if p.strip()]
    name = parts[0] if parts else str(row.get("name") or "")
    state = str(row.get("state") or (parts[1] if len(parts) > 1 else "") or "")
    country = str(row.get("country") or (parts[2] if len(parts) > 2 else "") or "")
    wid = str(row.get("winterSportsId") or "")
    key_points = dict(row.get("key_points") or {})
    notes = list(row.get("notes") or [])
    notes, key_points, report = apply_grounded_sanity(
        notes=notes,
        key_points=key_points,
        name=name,
        state=state,
        country=country,
        winter_sports_id=wid or None,
    )
    row["notes"] = notes
    row["key_points"] = key_points
    row["sanity"] = report

    card = report.get("ground_truth") or ground_truth_card(
        name=name, state=state, country=country, winter_sports_id=wid or None
    )
    for field in ("final", "contentMarkdown"):
        text = row.get(field)
        if not isinstance(text, str) or not text.strip():
            continue
        critique = grounded_critique(text, card)
        bad = {s.strip() for s in (critique.get("unsupported") or []) if str(s).strip()}
        if not bad:
            continue
        kept_paras: list[str] = []
        for para in text.split("\n\n"):
            sents = [
                sentence
                for sentence in re.split(r"(?<=[.!?])\s+", para)
                if sentence.strip() and sentence.strip() not in bad
            ]
            if sents:
                kept_paras.append(" ".join(sents))
        row[field] = "\n\n".join(kept_paras).strip()

    filters = filter_row(
        resort=label or name,
        tier=row.get("tier"),
        country=country or None,
        state=state or None,
        winter_sports_id=wid or None,
        page_id=row.get("pageId"),
        notes=notes,
        snippets=row.get("snippets") or [],
        key_points=key_points,
    )
    if wid:
        apply_overlay(filters, wid)
        filters["passes"] = [PASS_LABELS[k] for k in PASS_COLUMNS if filters.get(k) is True]
    row["filters"] = filters
    row["_clear_fields"] = _clear_fields_from_sanity(report, filters, notes=notes)
    return row


def outside_llm_critique(
    draft: str,
    card: dict[str, Any],
    *,
    base_url: str,
    model: str,
    num_ctx: int,
    timeout: float,
) -> dict[str, Any]:
    """Optional model pass that may only argue from the ground-truth card."""
    from .writing import _chat_json

    system = (
        "You are an outside fact checker for a ski atlas. "
        "Trust only GROUND_TRUTH for location and mega-pass membership. "
        "Flag draft sentences that put the resort in the wrong state/country, "
        "cite impossible nearby landmarks, or name a mega-pass not listed in GROUND_TRUTH.passes. "
        "If GROUND_TRUTH.passes is empty, do not invent pass membership. "
        "Output one JSON object: "
        '{"unsupported":["exact draft wording"],"fixes":["imperative fix"]}. '
        "Do not add new resort facts. Empty arrays if the draft is fine."
    )
    user = f"GROUND_TRUTH:\n{card}\n\nDRAFT:\n{draft}\n"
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
        )
    except Exception as exc:  # noqa: BLE001 — critique must not kill the page
        return {
            "checker": "grounded_llm",
            "unsupported": [],
            "fixes": [],
            "error": str(exc)[:300],
        }
    if not isinstance(payload, dict):
        return {"checker": "grounded_llm", "unsupported": [], "fixes": []}
    return {
        "checker": "grounded_llm",
        "unsupported": [str(x) for x in (payload.get("unsupported") or []) if str(x).strip()],
        "fixes": [str(x) for x in (payload.get("fixes") or []) if str(x).strip()],
    }
