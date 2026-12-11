"""Outline, writer, critic, editor, and extend passes."""
from __future__ import annotations

import json
import re
from typing import Any

from . import bedrock

from .brief import blocks_for_beat, default_visitor_beats, visitor_angle
from .config import (
    _tier_key,
    section_writing_for,
)
from .grounding import (
    _GROUNDING_RULE,
    _strip_ungrounded,
)
from .ollama_client import (
    OllamaJsonError,
    _chat_json,
    _num_predict,
    ollama_chat,
)
from .validators import (
    assign_sections,
    deterministic_critique,
    drop_duplicate_sentences,
    drop_foreign_sentences,
    drop_narrator_sentences,
    drop_stat_sentences,
    even_paragraphs,
    fold_stub_sentences,
    note_chars,
    paragraph_budgets,
    reconcile_distances,
    short_reason_for,
    unused_notes,
)


_STYLE = (
    "The page title is already the resort name. Do not start the page or a paragraph with that name. "
    "Do not use nestled, hidden gem, world-class, or other brochure cliches. "
    "Use only facts from NOTES. If a fact is missing, leave it out. "
    "Do not state superlatives or review-style praise as fact. "
    "Write in third person about the hill. Do not invent a narrator, a trip, a stay, a conversation, or a feeling. "
    "Use second person only for a practical instruction NOTES support (buy online in advance, carry the pass on the left side). "
    "Do not use em dashes or spaced hyphens as asides (no — and no phrase - like this - in the middle of a sentence). "
    "Prefer commas, periods, or parentheses instead. "
)

_VOICE_RULE = (
    "This is an essay in third person, not a harvest dump and not a travel diary. "
    "Lead with the strongest material in NOTES (the PAGE FORM), then cover only the parts NOTES support, in outline order. "
    "One thread through the page: each paragraph should advance the same subject, not open a new catalog heading. "
    "Forbidden in the body: an invented narrator, trip, stay, conversation, or feeling; stacked offers (skiing, golf, dining, and lodging); "
    "square-footage and capacity lists, SMS short codes, parking-spot numbers, pass sales copy; "
    "trail, lift, acreage, or vertical totals (the fact block already prints database stats). "
    "Prefer one concrete fact in a sentence over three nouns in a row. "
    "If NOTES are thin or mostly amenity copy, write a short page rather than emptying them or inventing a visit. "
    "Paragraphs may be uneven; match length to the material instead of forcing equal blocks. "
    "A sentence has a subject, a verb, and a detail from NOTES. "
    "Do not use a fragment as its own sentence (no 'The regulars know.' 'They know the timing.'). "
    "If a beat is thin, fold it into a neighbouring paragraph instead of a two-word closer. "
)

_TICKETS_ASIDE_RULE = (
    "Do not put exact dollar, euro, or pound ticket prices in the body or the tickets note. "
    "Prices go stale; use only a price band generality ($, $$, $$$, $$$$) when NOTES support one. "
    "Pass product names may appear when lodging discounts or lift access depend on them. "
)

_STORY_ORDER_RULE = (
    "Body order follows OUTLINE. The outline may open with overview, history, terrain, "
    "access, or stay, whichever NOTES support most strongly for this PAGE FORM. "
    "Skip parts NOTES do not support rather than forcing a full template "
    "(fold night riding into terrain when NOTES have it). "
)

_SMALL_MERGE_RULE = (
    "This is a small plate (2-3 paragraphs). Cover the parts NOTES support and merge "
    "thin parts into a neighbouring paragraph. A short page is correct when NOTES "
    "are thin; do not invent a part to complete a template. "
)


def _angle_rule(angle: dict[str, str] | None) -> str:
    if not angle:
        return ""
    return (
        f"PAGE FORM: {angle.get('label')}. {angle.get('brief')} "
        "Shape the whole page to this form: open with the strongest material, "
        "cover only the parts NOTES support, and skip unsupported parts instead of forcing a template. "
        "Write in third person about the hill. Do not invent a narrator, a trip, a stay, a conversation, or a feeling. "
    )


_SELECT_NOTES_RULE = (
    "NOTES are a pantry, not a checklist. Pick the few facts that serve the visitor angle "
    "and the current beat. Leave the rest unused. "
    "Do not copy rate sheets, phone numbers, deal codes, waterpark dimensions, cabana sizes, "
    "or 'book now' lines into the body. "
    "Do not write statewide encyclopedia (Keystone State, other resorts in a directory, "
    "OnTheSnow star categories, who is buying ski areas in the state) unless the note is "
    "about THIS hill. "
    "It is correct to finish under the character maximum if the leftover notes are catalog. "
    "Do not add a paragraph just because a note exists. "
)

_VOICE_EXAMPLE = (
    "STYLE EXAMPLE (a different hill; copy how a person talks, never the places):\n"
    "The lot is five minutes from the interstate, and the two nearest cities are about two hours away, "
    "so weekdays stay quieter and Saturdays fill with people who drove in for the day. "
    "The hill leans intermediate, with snowmaking on the main faces and a small lodge that fills at lunch.\n\n"
    "Snow is on the light side, maybe five feet a year, so snowmaking carries the early season "
    "and the pass is priced for people who ski twenty days a year. "
    "The carpet lift and the low-angle trails near the base serve families and first-time skiers, "
    "while experienced skiers lap the upper chair. Tubing runs on weekends only, when those extra cars are already here.\n"
    "END EXAMPLE. Now write THIS resort from NOTES only, in third person, in the PAGE FORM you were assigned.\n"
)

# Distilled from blader/humanizer (Wikipedia: Signs of AI writing). Full skill:
# .cursor/skills/humanizer/SKILL.md
_HUMANIZE_RULE = (
    "Sound like a person writing about a hill in plain third-person prose, not like a caption and not like a travel diary. "
    "Every sentence must add a fact. Kill these on sight: not-X-but-Y; one-line closers "
    "('that is the real win', 'that is the bargain', 'what holds it together'); "
    "sayings that sound deep ('at its core', 'the winter habit', 'Saturday belongs to the highway', "
    "'clocking a season', 'the patience of a place'); staged run-ups ('here is the thing'); "
    "forced triads; sales words (nestled, breathtaking, showcasing, testament, landscape, delve); "
    "serves as / boasts / features when is or has would do. "
    "Vary sentence length, but every sentence is a full sentence with a fact, not a three-word closer. "
    "Keep paragraphs even. Do not end a paragraph by restating it. "
)


_PREAMBLE_RE = re.compile(
    r"^(?:"
    r"here(?:'s| is) (?:the |a |your )?(?:paragraph|copy|blurb|draft|prose)[:\s]*|"
    r"atlas (?:paragraph|copy)[:\s]*|"
    r"sure[,!]?\s*(?:here(?:'s| is)[^:\n]*:?\s*)?"
    r")",
    re.IGNORECASE,
)

_PRICE_NOTE_TOPIC = frozenset({"price", "prices", "pass", "passes"})
_PASS_PRODUCT_RE = re.compile(
    r"\b(?:ikon|epic|indy|mountain collective|powder alliance|northeast value)\b",
    re.IGNORECASE,
)


def tickets_passes_aside(
    notes: list[dict[str, Any]],
    key_points: dict[str, Any] | None = None,
    *,
    as_of: str | None = None,
) -> str:
    """Short evergreen note: price band + mega-pass names. No exact dollar amounts."""
    from .filters import is_program_or_race_price, price_band_generality, resort_price

    bits: list[str] = []
    seen: set[str] = set()
    band, _shown = resort_price(key_points, notes)
    generality = price_band_generality(band)
    if generality:
        bits.append(f"Typical day tickets are {generality}")
        seen.add(generality.lower())
    money = re.compile(r"[$€£¥]|\b(?:usd|eur|cad|gbp)\s?\d|\d[\d,]*\s?(?:usd|eur|cad|gbp)\b", re.I)

    def evergreen_sentences(text: str) -> list[str]:
        # The aside is evergreen: keep only sentences with no exact price and
        # no program/race price. A pass sentence next to a $859 add-on price
        # keeps the pass half and drops the sales-copy half.
        kept: list[str] = []
        for sentence in re.split(r"(?<=[.!?])\s+", text.strip()):
            sentence = sentence.strip()
            if not sentence or money.search(sentence) or is_program_or_race_price(sentence):
                continue
            kept.append(sentence.rstrip("."))
        return kept

    for note in notes:
        topic = str(note.get("topic") or "").lower()
        text = str(note.get("text") or "").strip()
        if not text:
            continue
        if topic in _PRICE_NOTE_TOPIC or _PASS_PRODUCT_RE.search(text):
            if topic in {"price", "prices"} and not _PASS_PRODUCT_RE.search(text):
                continue
            for sentence in evergreen_sentences(text):
                key = re.sub(r"\s+", " ", sentence.lower())[:160]
                if key in seen:
                    continue
                seen.add(key)
                bits.append(sentence)
    if key_points:
        for item in key_points.get("pass_products") or []:
            if not isinstance(item, dict):
                continue
            value = str(item.get("value") or "").strip()
            # Pass products should be short names ("Ikon"); long scraped
            # paragraphs (own-pass price schedules etc.) do not belong here.
            if not value or len(value) > 60 or money.search(value):
                continue
            label = f"Multi-mountain pass: {value}"
            if label.lower() not in seen:
                seen.add(label.lower())
                bits.append(label)
    if not bits:
        return ""
    body = ". ".join(bits[:6])
    if not body.endswith("."):
        body += "."
    _ = as_of  # kept for call-site compatibility; evergreen note is not dated
    return f"Tickets and passes\n{body}"


def attach_tickets_aside(
    prose: str,
    notes: list[dict[str, Any]],
    key_points: dict[str, Any] | None = None,
    *,
    as_of: str | None = None,
) -> str:
    """Append the tickets aside once; strip a model-written duplicate if present."""
    aside = tickets_passes_aside(notes, key_points, as_of=as_of)
    if not aside:
        return (prose or "").rstrip()
    body = re.sub(
        r"\n*Tickets and passes(?:\s*\(as of [^)]+\))?\s*\n.*\Z",
        "",
        (prose or "").rstrip(),
        flags=re.IGNORECASE | re.DOTALL,
    ).rstrip()
    return f"{body}\n\n{aside}"


def outline_beats(
    notes: list[dict[str, Any]],
    *,
    resort_label: str,
    beat_cap: int,
    base_url: str,
    model: str,
    num_ctx: int,
    timeout: float,
    brief: str | None = None,
    angle: dict[str, str] | None = None,
    tier: str = "small",
) -> list[str]:
    angle = angle or visitor_angle(tier, resort_label=resort_label)
    cap = min(beat_cap, 5)
    system = (
        "You are the outline pass. Plan the PAGE from NOTES as one atlas article. "
        "Output one JSON object and nothing else. "
        '{"beats":["short beat, 18 words or fewer"]}. '
        "The story parts are overview, history, terrain, access, and stay. "
        "Order them by PAGE FORM: open with whichever part NOTES support most strongly, "
        "then the rest in a sensible sequence. "
        f"Use at most {cap} beats, and fewer when NOTES are thin (a thin page gets two or three beats, not five). "
        "The first beat MUST use the strongest hook that appears in NOTES for this PAGE FORM, "
        "not a generic 'this is a family hill' line. "
        + _angle_rule(angle)
        + "Do not create a beat for day-ticket prices or pass products. "
        "Each beat is a story job, not a topic label. Use only NOTES. Do not add facts. "
        "Skip any part NOTES do not support. Keep overview unless the PAGE FORM leads elsewhere. "
        "The page title is already the resort name."
    )
    material = brief.strip() if brief and brief.strip() else json.dumps(notes, ensure_ascii=False)
    try:
        payload = _chat_json(
            base_url=base_url,
            model=model,
            system_text=system,
            user_text=(
                f"Resort: {resort_label}\nANGLE: {angle.get('label')}\n\n"
                f"PAGE BRIEF / NOTES:\n{material}\n"
            ),
            temperature=0.35,
            num_predict=max(400, cap * 48),
            num_ctx=num_ctx,
            timeout=timeout,
        )
    except (json.JSONDecodeError, OllamaJsonError):
        raw = None
    else:
        raw = payload.get("beats")
    fallback = default_visitor_beats(brief or "", cap, angle=angle)
    if not isinstance(raw, list):
        return fallback or [n["text"] for n in notes[:cap]]
    beats = [str(b).strip() for b in raw if str(b).strip()]
    heading_only = bool(beats) and all(
        re.fullmatch(r"[a-z][a-z_ ]{0,20}", b.lower()) and " " not in b.strip()
        for b in beats
    )
    if heading_only or not beats:
        return fallback or beats[:cap] or [n["text"] for n in notes[:cap]]
    return beats[:cap]


def _clean_prose(text: str) -> str:
    s = text.strip()
    s = re.sub(r"^```(?:\w+)?\s*", "", s)
    s = re.sub(r"\s*```$", "", s)
    s = _PREAMBLE_RE.sub("", s).strip()
    s = re.sub(r"^#+\s+.*\n+", "", s).strip()
    return bedrock.strip_banned_travel_cliches(s)


def _reader_fixes(draft: str, notes: list[dict[str, Any]], name: str = "") -> list[str]:
    """Tell the editor to put back a reader fact the draft dropped."""
    blob = " ".join(str(note.get("text") or "") for note in notes)
    draft_l = draft.lower()
    fixes: list[str] = []
    opened = draft_l.lstrip()
    if name and opened.startswith(name.lower()):
        fixes.append("The page title is the resort name. Rewrite the opening so it does not start with that name.")
    if re.search(r"\b(18|19|20)\d{2}\b", blob) and not re.search(r"\b(18|19|20)\d{2}\b", draft):
        fixes.append("Put the opening year from NOTES back into the paragraph.")
    if re.search(r"\b(?:budget-friendly|mid-range|premium)\b.*ticket|day tickets? typically|price band|\b\${1,4}\b", blob, re.IGNORECASE) and not re.search(
        r"budget-friendly|mid-range|premium|\b\${1,4}\b|day ticket", draft, re.IGNORECASE
    ):
        fixes.append("If NOTES give a price band ($, $$, $$$, $$$$), mention that generality — not an exact dollar amount.")
    if re.search(r"minutes|km from|kilomet|drive from|airport|southwest", blob, re.IGNORECASE) and not re.search(
        r"minutes|\bkm\b|kilomet|drive|airport|southwest", draft_l
    ):
        fixes.append("Include how a visitor gets there, using the distance or city in NOTES.")
    if re.search(r"not-for-profit|nonprofit|ski club|members|beginners|locals|families", blob, re.IGNORECASE) and not re.search(
        r"not-for-profit|nonprofit|club|member|beginner|local|famil", draft_l
    ):
        fixes.append("Say who skis there and who the hill is for, using NOTES.")
    return fixes


def _fit_to_layout(text: str, tier: str) -> str:
    """Deterministic cut if the model will not cut itself. Keeps paragraph breaks."""
    goal = bedrock.copy_goal_for_tier(tier)
    paras = [re.split(r"(?<=[.!?])\s+", p) for p in bedrock._paragraphs(text)]

    def joined() -> str:
        return "\n\n".join(" ".join(s) for s in paras if s)

    while len(paras) > goal.paragraphs[1]:
        paras[-2].extend(paras.pop())
    while bedrock._copy_over_max(bedrock.measure_copy(joined(), tier), goal):
        if len(paras[-1]) > 1:
            paras[-1].pop()
        elif len(paras) > 1:
            paras.pop()
        else:
            break
    return joined()


def write_draft(
    notes: list[dict[str, Any]],
    beats: list[str],
    *,
    resort_label: str,
    tier: str,
    base_url: str,
    model: str,
    num_ctx: int,
    timeout: float,
    brief: str | None = None,
    angle: dict[str, str] | None = None,
) -> str:
    key = _tier_key(tier)
    length_rule = bedrock.layout_instruction(key) + " "
    angle = angle or visitor_angle(tier, resort_label=resort_label)
    merge = _SMALL_MERGE_RULE if key == "small" else (
        "Write in full paragraphs whose length follows the material; do not force equal blocks. "
        "If a story part has little in NOTES, merge it into a neighbor. No stub paragraphs. "
    )
    system = (
        "You are the atlas writer writing in third person. Follow OUTLINE order. Use only NOTES. "
        "Write one continuous article. Each paragraph must hand off to the next so the page reads as one piece, "
        "not as disconnected fact blocks. End a paragraph so the next beat can begin without a hard reset. "
        + _VOICE_RULE
        + _angle_rule(angle)
        + merge
        + _STORY_ORDER_RULE
        + _TICKETS_ASIDE_RULE
        + "When notes include the opening year, public versus private, or the setting, use them. "
        "The town is already on the map, so do not write a sentence that only says where it is. "
        "Prefer notes about who skied there, the club, where to stay, night riding, and the on-mountain scene. "
        "Keep the opening year in the history paragraph. "
        "Cut a nearby golf club, banquet hall, or event-space detail before you cut the drive, the year, or who it is for. "
        + "Prefer a coherent page under the character maximum over listing leftover facts to fill the plate. "
        + "If NOTES are thin, finish well under the length range rather than padding or inventing material. "
        + length_rule
        + _SELECT_NOTES_RULE
        + "Do not add years, prices, pass names, or places that are not in NOTES. "
        + "Do not recite vertical, trails, lifts, or acreage. "
        + "The resort name, the lifts, the trails, and the vertical drop are already printed on the page from the database. "
        + "Do not open with the resort name, the state, or the country. Do not repeat those database facts. "
        + "Open with an overview of the hill and who it suits, then history, then keep moving through the outline. "
        + _STYLE
        + "One blank line between paragraphs. No title, no bullets, no markdown. "
        + _GROUNDING_RULE
        + " "
        + bedrock._BANNED_TRAVEL_CLICHES_RULE
        + " "
        + bedrock._ATLAS_PROSE_LEADIN_RULE
        + " "
        + _HUMANIZE_RULE
        + " "
        + _VOICE_EXAMPLE
    )
    user = (
        f"Resort: {resort_label}\nANGLE: {angle.get('label')}\n\n"
        f"OUTLINE:\n{json.dumps(beats, ensure_ascii=False)}\n\n"
        f"NOTES:\n{json.dumps(notes, ensure_ascii=False)}\n"
    )
    raw = ollama_chat(
        base_url=base_url,
        model=model,
        system_text=system,
        user_text=user,
        temperature=0.45,
        num_predict=_num_predict(key),
        num_ctx=num_ctx,
        timeout=timeout,
    )
    return _strip_ungrounded(_clean_prose(raw), notes, tier, resort_label)


def humanize_draft(
    draft: str,
    notes: list[dict[str, Any]],
    *,
    resort_label: str,
    tier: str,
    base_url: str,
    model: str,
    num_ctx: int,
    timeout: float,
    angle: dict[str, str] | None = None,
) -> str:
    """One pass: same facts, no AI tells. blader/humanizer, embedded mode."""
    if not (draft or "").strip():
        return draft
    angle = angle or visitor_angle(tier, resort_label=resort_label)
    system = (
        "Rewrite DRAFT so it reads as plain third-person prose by a person, not like AI and not like a travel diary. "
        "Keep every name, year, distance, and place. Do not add facts. "
        "Delete sentences that narrate an invented visit (a trip taken, a stay, a conversation, a feeling) instead of rewriting them into third person. "
        "Delete trail, lift, acreage, and vertical totals; the fact block already prints database stats. "
        "Return only the rewritten essay. No list of tells. "
        + _angle_rule(angle)
        + _HUMANIZE_RULE
        + _STYLE
        + "Plain paragraphs, one blank line between them. "
    )
    raw = ollama_chat(
        base_url=base_url,
        model=model,
        system_text=system,
        user_text=(
            f"Resort: {resort_label}\n\nNOTES:\n{json.dumps(notes, ensure_ascii=False)}\n\n"
            f"DRAFT:\n{draft}\n"
        ),
        temperature=0.3,
        num_predict=_num_predict(tier),
        num_ctx=num_ctx,
        timeout=timeout,
    )
    cleaned = _strip_ungrounded(_clean_prose(raw), notes, tier, resort_label)
    return cleaned if cleaned.strip() else draft


def critique_draft(
    draft: str,
    notes: list[dict[str, Any]],
    *,
    tier: str,
    base_url: str,
    model: str,
    num_ctx: int,
    timeout: float,
) -> dict[str, Any]:
    goal = bedrock.copy_goal_for_tier(tier)
    measured = bedrock.measure_copy(draft, tier)
    over = bedrock._copy_over_max(measured, goal)
    if over:
        length_fix = "One fix must say which sentences or paragraph to cut to get under every maximum. "
    elif bedrock._copy_under_min(measured, goal):
        length_fix = (
            "Do not ask for a cut. Do not ask to paste leftover NOTES. "
            "A short visit story is better than a longer list. "
        )
    else:
        length_fix = "The length is in range. Do not ask for a cut or an addition. "
    system = (
        "You are the critic and fact checker. Compare DRAFT to NOTES. "
        "Output one JSON object and nothing else. No extra keys. Schema: "
        '{"unsupported":["exact wording from the draft that NOTES do not support"],'
        '"cliches":["banned phrase that appears in the draft"],'
        '"fixes":["one imperative fix"]}. '
        f"{bedrock._measured_brief(measured, goal)} "
        f"{length_fix}"
        "fixes must not introduce a new fact. "
        "Flag nestled, hidden gem, world-class, and essay openers such as Overall or Historically. "
        "Also list under unsupported any sentence about weather, snow, scenery, mood, fireplaces, or atmosphere, and any sentence no NOTES item backs. "
        "Also list under unsupported any first-person sentence that narrates a trip, stay, conversation, or feeling, "
        "and any sentence stating trail, lift, acreage, or vertical totals (those are printed on the page from the database). "
        "If the draft is fine, return empty arrays."
    )
    user = f"NOTES:\n{json.dumps(notes, ensure_ascii=False)}\n\nDRAFT:\n{draft}\n"
    try:
        payload = _chat_json(
            base_url=base_url,
            model=model,
            system_text=system,
            user_text=user,
            temperature=0.1,
            num_predict=500,
            num_ctx=num_ctx,
            timeout=timeout,
        )
    except json.JSONDecodeError:
        return {"unsupported": [], "cliches": [], "fixes": []}
    out: dict[str, Any] = {}
    for key in ("unsupported", "cliches", "fixes"):
        raw = payload.get(key)
        if isinstance(raw, list):
            out[key] = [str(x).strip() for x in raw if str(x).strip()]
        else:
            out[key] = []
    draft_lower = draft.lower()
    if not over:
        out["fixes"] = [fix for fix in out["fixes"] if not re.search(r"\bcuts?\b", fix, re.IGNORECASE)]
    out["cliches"] = [phrase for phrase in out["cliches"] if phrase.lower() in draft_lower]
    out["unsupported"] = [
        claim
        for claim in out["unsupported"]
        if _claim_in_draft(claim, draft)
    ]
    out["checker"] = "llm"
    return out


def _claim_in_draft(claim: str, draft: str) -> bool:
    """Drop critic items that are not phrases from the draft ('sentence about mood')."""
    if claim.lower() in {"claim in the draft that notes do not support"}:
        return False
    blob = draft.lower()
    if claim.lower() in blob:
        return True
    words = [w for w in re.findall(r"[a-z0-9']+", claim.lower()) if len(w) > 3]
    if not words:
        return False
    return sum(w in blob for w in words) >= max(2, int(0.6 * len(words)))


def edit_draft(
    draft: str,
    notes: list[dict[str, Any]],
    critique: dict[str, Any],
    *,
    resort_label: str,
    tier: str,
    base_url: str,
    model: str,
    num_ctx: int,
    timeout: float,
) -> str:
    goal = bedrock.copy_goal_for_tier(tier)
    system = (
        "You are the editor. Apply CRITIQUE fixes. "
        f"{bedrock._measured_brief(bedrock.measure_copy(draft, tier), goal)} "
        f"{bedrock.layout_instruction(tier)} "
        "If the draft is already inside the range, do not shorten it. "
        "Do not add any fact that is not already in NOTES or the draft. "
        "Delete unsupported claims and banned phrases. "
        "Write in third person. Delete first-person visit sentences (trips, stays, conversations, feelings) and trail/lift/acre/vertical totals instead of paraphrasing them. "
        "Replace em dashes and spaced hyphen asides with commas, periods, or parentheses. "
        + _TICKETS_ASIDE_RULE
        + _GROUNDING_RULE
        + " Never invent facts to reach length. Cut catalog lists before you cut the visit story. "
        "The page title is already the resort name, and the fact block already lists lifts, trails, and vertical drop. "
        "If the draft opens with the resort name, the state, or the country, rewrite the opening. Do not repeat those mountain facts. "
        "Plain paragraphs only, one blank line between paragraphs. No title, no markdown. "
        + _STYLE
        + bedrock._BANNED_TRAVEL_CLICHES_RULE
    )
    user = (
        f"Resort: {resort_label}\n\nNOTES:\n{json.dumps(notes, ensure_ascii=False)}\n\n"
        f"CRITIQUE:\n{json.dumps(critique, ensure_ascii=False)}\n\nDRAFT:\n{draft}\n"
    )
    raw = ollama_chat(
        base_url=base_url,
        model=model,
        system_text=system,
        user_text=user,
        temperature=0.2,
        num_predict=_num_predict(tier),
        num_ctx=num_ctx,
        timeout=timeout,
    )
    return _fit_to_layout(_strip_ungrounded(_clean_prose(raw), notes, tier, resort_label), tier)


def extend_draft(
    draft: str,
    notes: list[dict[str, Any]],
    *,
    resort_label: str,
    tier: str,
    base_url: str,
    model: str,
    num_ctx: int,
    timeout: float,
) -> str:
    """One pass that adds NOTES material when the edit lands under a minimum."""
    goal = bedrock.copy_goal_for_tier(tier)
    if not bedrock._copy_under_min(bedrock.measure_copy(draft, tier), goal):
        return draft
    system = (
        "You are the editor. The draft is under its print-column minimum. "
        f"{bedrock._measured_brief(bedrock.measure_copy(draft, tier), goal)} "
        f"{bedrock.layout_instruction(tier)} "
        "A short grounded page beats a padded one: if unused NOTES are thin or catalog, return the draft unchanged. "
        "Otherwise keep every existing sentence and add from unused *story* NOTES only "
        "(history, who runs it, terrain character, how you get there, where you stay). "
        "Do not copy unused catalog NOTES. "
        "Do not repeat an idea already in the draft, and do not add any fact that is not in NOTES. "
        "Do not recite vertical, trails, lifts, or acreage. "
        "Plain paragraphs only, one blank line between paragraphs. No title, no markdown. "
        + _GROUNDING_RULE
        + " If leftover NOTES are catalog, return the draft unchanged. "
        + bedrock._BANNED_TRAVEL_CLICHES_RULE
        + " "
        + bedrock._ATLAS_PROSE_LEADIN_RULE
    )
    user = (
        f"Resort: {resort_label}\n\nNOTES:\n{json.dumps(notes, ensure_ascii=False)}\n\n"
        f"DRAFT:\n{draft}\n"
    )
    raw = ollama_chat(
        base_url=base_url,
        model=model,
        system_text=system,
        user_text=user,
        temperature=0.3,
        num_predict=_num_predict(tier),
        num_ctx=num_ctx,
        timeout=timeout,
    )
    longer = _fit_to_layout(_strip_ungrounded(_clean_prose(raw), notes, tier, resort_label), tier)
    if bedrock._char_count(longer) <= bedrock._char_count(draft):
        return draft
    return longer


def write_from_outline(
    notes: list[dict[str, Any]],
    beats: list[str],
    *,
    resort_label: str,
    tier: str,
    base_url: str,
    model: str,
    num_ctx: int,
    timeout: float,
    brief: str | None = None,
    name: str = "",
) -> str:
    """One paragraph per narrative outline beat, using the brief blocks that belong to that beat."""
    parts: list[str] = []
    usable_beats = [b for b in beats if blocks_for_beat(b, brief or "", notes)]
    for index, beat in enumerate(usable_beats):
        group = blocks_for_beat(beat, brief or "", notes)
        if not group:
            continue
        room = max(280, min(note_chars(group) + 100, 1400))
        prev = parts[-1][-180:] if parts else ""
        nxt = usable_beats[index + 1] if index + 1 < len(usable_beats) else ""
        handoff = (
            f"Previous paragraph ended: {prev!r}. Continue the article; do not restart the page. "
            if prev
            else "This is the opening paragraph. Open on the strongest fact for this beat; do not dump a fact list. "
        )
        handoff += (
            f"End so the next paragraph can cover: {nxt}. "
            if nxt
            else "This is the closing paragraph; leave one lasting detail, not a hard stop mid-article. "
        )
        system = (
            "You are the writer. Write one paragraph for this story beat in a continuous article. "
            f"The beat is: {beat}. "
            f"About {room} characters (stay between {max(180, room - 80)} and {room + 120}). "
            + handoff
            + _TICKETS_ASIDE_RULE
            + "Use only the BLOCKS. Do not guess a ticket price. "
            "A pass name may appear only if the blocks tie it to lodging or access. "
            "Do not start with the resort name. Plain prose. No title, no markdown, no bullet list. "
            + _STYLE
            + _GROUNDING_RULE
        )
        raw = ollama_chat(
            base_url=base_url,
            model=model,
            system_text=system,
            user_text=(
                f"Resort: {resort_label}\n\nOUTLINE BEAT: {beat}\n\n"
                f"BLOCKS:\n{json.dumps(group, ensure_ascii=False)}\n"
            ),
            temperature=0.3,
            num_predict=max(400, room // 2),
            num_ctx=num_ctx,
            timeout=timeout,
        )
        paragraph = _clean_prose(raw).replace("\n", " ").strip()
        if paragraph:
            parts.append(paragraph)
    text = "\n\n".join(parts)
    return _strip_ungrounded(text, notes, tier, name or resort_label)


def rewrite_draft(
    draft: str,
    notes: list[dict[str, Any]],
    beats: list[str],
    *,
    resort_label: str,
    tier: str,
    base_url: str,
    model: str,
    num_ctx: int,
    timeout: float,
    brief: str | None = None,
    angle: dict[str, str] | None = None,
) -> str:
    """Whole-page rewrite after the editor: one article in outline order."""
    goal = bedrock.copy_goal_for_tier(tier)
    angle = angle or visitor_angle(tier, resort_label=resort_label)
    merge = _SMALL_MERGE_RULE if _tier_key(tier) == "small" else ""
    system = (
        "You rewrite the edited draft as plain third-person atlas prose shaped by the PAGE FORM. "
        "Follow OUTLINE order. "
        + _VOICE_RULE
        + _angle_rule(angle)
        + merge
        + "Keep the visit story. Do not pull leftover NOTES into the rewrite to fill space. Do not add facts. "
        + _STORY_ORDER_RULE
        + _TICKETS_ASIDE_RULE
        + "Weave a through-line: each paragraph must hand off to the next. "
        "Smooth hard resets between topic blocks; the page should feel like one article, not a fact sheet. "
        "Write in third person. Delete first-person visit sentences and trail/lift/acre/vertical totals instead of paraphrasing them. Strip em dashes and spaced hyphen asides. "
        "Do not open with the resort name. Do not paste outline headings. "
        f"{bedrock._measured_brief(bedrock.measure_copy(draft, tier), goal)} "
        f"{bedrock.layout_instruction(tier)} "
        "Plain paragraphs, one blank line between them. No title, no markdown. "
        + _STYLE
        + _GROUNDING_RULE
        + " "
        + bedrock._BANNED_TRAVEL_CLICHES_RULE
        + " "
        + _HUMANIZE_RULE
        + " "
        + _VOICE_EXAMPLE
    )
    user = (
        f"Resort: {resort_label}\nANGLE: {angle.get('label')}\n\n"
        f"OUTLINE:\n{json.dumps(beats, ensure_ascii=False)}\n\n"
        f"NOTES:\n{json.dumps(notes, ensure_ascii=False)}\n\n"
        f"EDITED DRAFT:\n{draft}\n"
    )
    raw = ollama_chat(
        base_url=base_url,
        model=model,
        system_text=system,
        user_text=user,
        temperature=0.25,
        num_predict=_num_predict(tier),
        num_ctx=num_ctx,
        timeout=timeout,
    )
    rewritten = _fit_to_layout(_strip_ungrounded(_clean_prose(raw), notes, tier, resort_label), tier)
    if not rewritten.strip():
        return draft
    return rewritten


def write_by_section(
    notes: list[dict[str, Any]],
    *,
    resort_label: str,
    tier: str,
    base_url: str,
    model: str,
    num_ctx: int,
    timeout: float,
    name: str = "",
) -> str:
    """One paragraph per topic group, each with a character budget from layout_goal."""
    budgets = paragraph_budgets(tier)
    grouped = assign_sections(notes, [key for key, _budget in budgets])
    parts: list[str] = []
    for section, budget in budgets:
        group = grouped.get(section) or []
        if not group:
            continue
        room = max(budget, min(note_chars(group) + 120, 1600))
        system = (
            f"You are the writer. Write one paragraph of about {room} characters "
            f"(stay between {max(180, room - 80)} and {room + 120}). "
            f"The paragraph covers only this topic: {section}. "
            "Paraphrase. Do not list the NOTES in order. "
            + _STYLE
            + "Plain prose. No title, no markdown, no bullet list. "
            + _GROUNDING_RULE
        )
        raw = ollama_chat(
            base_url=base_url,
            model=model,
            system_text=system,
            user_text=(
                f"Resort: {resort_label}\n\nNOTES:\n{json.dumps(group, ensure_ascii=False)}\n"
            ),
            temperature=0.3,
            num_predict=max(400, room // 2),
            num_ctx=num_ctx,
            timeout=timeout,
        )
        paragraph = _clean_prose(raw).replace("\n", " ").strip()
        if paragraph:
            parts.append(paragraph)
    text = "\n\n".join(parts)
    return _strip_ungrounded(text, notes, tier, name or resort_label)


def produce_draft(
    notes: list[dict[str, Any]],
    beats: list[str],
    *,
    resort_label: str,
    tier: str,
    base_url: str,
    model: str,
    num_ctx: int,
    timeout: float,
    name: str = "",
    section_writing: bool | None = None,
    brief: str | None = None,
    angle: dict[str, str] | None = None,
) -> str:
    use_sections = section_writing_for(tier) if section_writing is None else section_writing
    if use_sections:
        return write_by_section(
            notes,
            resort_label=resort_label,
            tier=tier,
            base_url=base_url,
            model=model,
            num_ctx=num_ctx,
            timeout=timeout,
            name=name,
        )
    # One writer call for the whole page. Per-beat write_from_outline burned up to
    # ~14 OpenRouter calls on large plates for little quality gain.
    return write_draft(
        notes,
        beats,
        resort_label=resort_label,
        tier=tier,
        base_url=base_url,
        model=model,
        num_ctx=num_ctx,
        timeout=timeout,
        brief=brief,
        angle=angle,
    )


def _stitch_unused_notes(text: str, leftover: list[dict[str, Any]], tier: str) -> str:
    """Do not paste leftover NOTES onto the page. A short essay beats a note dump."""
    return text


def length_control_loop(
    draft: str,
    notes: list[dict[str, Any]],
    *,
    resort_label: str,
    tier: str,
    base_url: str,
    model: str,
    num_ctx: int,
    timeout: float,
    passes: int = 4,
) -> tuple[str, str | None, list[dict[str, Any]]]:
    """Do not pad a short essay with leftover NOTES. Voice beats the print minimum."""
    leftover = unused_notes(draft, notes)
    reason = short_reason_for(draft, notes, tier)
    if reason == "writer_underused_notes":
        reason = None
    return draft, reason, leftover


def finish_prose(
    text: str,
    notes: list[dict[str, Any]],
    *,
    name: str,
    country: str | None,
    state: str | None,
    tier: str,
) -> str:
    """Apply note distances, drop foreign sentences, and scrub duplicate sentences in code."""
    text = drop_narrator_sentences(text)
    text = drop_stat_sentences(text)
    text = reconcile_distances(text, notes)
    text = drop_foreign_sentences(text, notes, name=name, country=country, state=state)
    text = drop_duplicate_sentences(text)
    text = fold_stub_sentences(text)
    text = even_paragraphs(text, tier)
    return _fit_to_layout(text, tier) if text.strip() else text


def verify_draft_against_notes(
    draft: str,
    notes: list[dict[str, Any]],
    *,
    key_points: dict[str, Any] | None = None,
    base_url: str,
    model: str,
    num_ctx: int,
    timeout: float,
) -> dict[str, Any]:
    """Third pass: each claim vs NOTES/JSON. No new facts."""
    system = (
        "You verify DRAFT against GROUND_JSON only. "
        "Output one JSON object: "
        '{"contradictions":["draft claim that conflicts with GROUND_JSON"],'
        '"unsupported":["draft claim GROUND_JSON does not contain"],'
        '"fixes":["imperative fix that deletes or rewrites using GROUND_JSON only"]}. '
        "Do not add facts. Empty arrays if the draft is consistent."
    )
    ground = {"notes": notes, "key_points": key_points or {}}
    try:
        payload = _chat_json(
            base_url=base_url,
            model=model,
            system_text=system,
            user_text=f"GROUND_JSON:\n{json.dumps(ground, ensure_ascii=False)}\n\nDRAFT:\n{draft}\n",
            temperature=0.1,
            num_predict=700,
            num_ctx=num_ctx,
            timeout=timeout,
        )
    except (json.JSONDecodeError, OllamaJsonError, Exception) as exc:  # noqa: BLE001
        return {
            "checker": "verify",
            "contradictions": [],
            "unsupported": [],
            "fixes": [],
            "error": str(exc)[:300],
        }
    if not isinstance(payload, dict):
        return {"checker": "verify", "contradictions": [], "unsupported": [], "fixes": []}
    out: dict[str, Any] = {"checker": "verify"}
    for key in ("contradictions", "unsupported", "fixes"):
        raw = payload.get(key)
        items = [str(x).strip() for x in raw if str(x).strip()] if isinstance(raw, list) else []
        if key != "fixes":
            items = [item for item in items if _claim_in_draft(item, draft)]
        out[key] = items
    return out


def critique_for_draft(
    draft: str,
    notes: list[dict[str, Any]],
    *,
    tier: str,
    name: str,
    country: str | None,
    state: str | None,
    base_url: str,
    model: str | None,
    num_ctx: int,
    timeout: float,
    use_llm: bool,
    winter_sports_id: str | None = None,
    latitude: float | None = None,
    longitude: float | None = None,
    key_points: dict[str, Any] | None = None,
    verify_model: str | None = None,
) -> dict[str, Any]:
    """Deterministic + grounded geo/pass checks. Optional model critics cannot invent facts."""
    from .sanity import grounded_critique, ground_truth_card, outside_llm_critique

    det = deterministic_critique(draft, notes, name=name, country=country, state=state, tier=tier)
    card = ground_truth_card(
        name=name,
        state=state,
        country=country,
        winter_sports_id=winter_sports_id,
        latitude=latitude,
        longitude=longitude,
    )
    grounded = grounded_critique(draft, card)
    det["grounded"] = grounded
    det["fixes"] = list(dict.fromkeys([*(det.get("fixes") or []), *(grounded.get("fixes") or [])]))
    det["unsupported"] = list(
        dict.fromkeys([*(det.get("unsupported") or []), *(grounded.get("unsupported") or [])])
    )
    verify_name = verify_model or (model if use_llm and model and model != "deterministic" else None)
    if verify_name:
        verify = verify_draft_against_notes(
            draft,
            notes,
            key_points=key_points,
            base_url=base_url,
            model=verify_name,
            num_ctx=num_ctx,
            timeout=timeout,
        )
        det["verify"] = verify
        det["fixes"] = list(dict.fromkeys([*(det.get("fixes") or []), *(verify.get("fixes") or [])]))
        det["unsupported"] = list(
            dict.fromkeys([*(det.get("unsupported") or []), *(verify.get("unsupported") or [])])
        )
        det["contradictions"] = list(
            dict.fromkeys([*(det.get("contradictions") or []), *(verify.get("contradictions") or [])])
        )
    if not use_llm or not model or model == "deterministic":
        return det
    llm = critique_draft(
        draft,
        notes,
        tier=tier,
        base_url=base_url,
        model=model,
        num_ctx=num_ctx,
        timeout=timeout,
    )
    outside = outside_llm_critique(
        draft,
        card,
        base_url=base_url,
        model=model,
        num_ctx=num_ctx,
        timeout=timeout,
    )
    llm["deterministic"] = {
        "unsupported": det["unsupported"],
        "contradictions": det["contradictions"],
        "unused_notes": det["unused_notes"],
    }
    llm["grounded"] = grounded
    llm["outside"] = outside
    llm["verify"] = det.get("verify") or {}
    llm["fixes"] = list(
        dict.fromkeys(
            [
                *llm.get("fixes", []),
                *det.get("fixes", []),
                *outside.get("fixes", []),
                *((det.get("verify") or {}).get("fixes") or []),
            ]
        )
    )
    llm["contradictions"] = list(dict.fromkeys(det.get("contradictions") or []))
    llm["unused_notes"] = det["unused_notes"]
    llm["unsupported"] = list(
        dict.fromkeys(
            [
                *llm.get("unsupported", []),
                *det.get("unsupported", []),
                *outside.get("unsupported", []),
            ]
        )
    )
    return llm
