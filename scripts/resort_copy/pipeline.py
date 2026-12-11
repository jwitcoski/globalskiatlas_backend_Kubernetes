"""Run the five passes for one resort."""
from __future__ import annotations

import sys
import time
from typing import Any, Callable

from . import bedrock

from .config import (
    TIER_BEATS,
    TIER_PAGES,
    TIER_SEARCH_CTX,
    TIER_SNIPPETS,
    _tier_key,
    cache_root,
    fact_min_for,
    search_ladder_for,
    write_char_floor_for,
    write_floor_for,
)
from .brief import (
    compact_key_points,
    default_visitor_beats,
    inject_fact_notes,
    page_brief,
    usable_note_chars,
    visitor_angle,
    writing_notes,
)
from .filters import (
    extract_filters,
    filter_row,
    missing_amenity_topics,
)
from .key_points import assemble_key_points
from .notes import (
    _color_notes,
    _missing_topics,
)
from .stickies import (
    run_sticky_search,
)
from .snippets import (
    _drop_pages_about_other_places,
    _keep_grounded,
    _select_snippets,
)
from .topup import (
    LARGE_EXTRA_NOTES,
    LARGE_EXTRA_WINDOWS,
    dedupe_notes,
    top_up_notes,
)
from .validators import (
    is_placeholder_name,
    sanitize_notes,
    section_for_note,
    short_reason_for,
    unused_notes,
    note_char_target,
    note_chars,
    story_notes,
)
from .sanity import apply_grounded_sanity
from .writing import (
    _reader_fixes,
    attach_tickets_aside,
    critique_for_draft,
    edit_draft,
    finish_prose,
    humanize_draft,
    length_control_loop,
    outline_beats,
    produce_draft,
    rewrite_draft,
    write_draft,
)

CheckpointCallback = Callable[[str, dict[str, Any]], None]


def _gap_topics(notes: list[dict[str, Any]]) -> list[str]:
    gaps = list(_missing_topics(notes))
    # Core-revenue amenities: ask until rentals/lessons are established from
    # notes evidence, even when the rest of the pile is already full.
    for topic in missing_amenity_topics(notes=notes):
        if topic not in gaps:
            gaps.append(topic)
    have = {section_for_note(note) for note in notes}
    for section in (
        "history",
        "access",
        "terrain",
        "prices",
        "passes",
        "lodging",
        "scene",
        "who",
        "season",
        "school",
    ):
        if section not in have:
            gaps.append(section)
    return gaps


# A pile this close to the write floor gets one more bounded, gap-targeted top-up before the
# page is declared insufficient. The floors themselves do not move.
NEAR_MISS_NOTES = 3
NEAR_MISS_CHAR_RATIO = 0.85
NEAR_MISS_WINDOWS = 6
NEAR_MISS_NOTE_GOAL = 8


def _near_miss(notes: list[dict[str, Any]], tier: str) -> bool:
    """Short of the floor, but within NEAR_MISS_NOTES notes or ~15% of the character floor."""
    n_have, n_need = len(notes), write_floor_for(tier)
    c_have, c_need = usable_note_chars(notes), write_char_floor_for(tier)
    if n_have >= n_need and c_have >= c_need:
        return False
    notes_close = n_have >= n_need - NEAR_MISS_NOTES
    chars_close = c_have >= NEAR_MISS_CHAR_RATIO * c_need
    return notes_close or chars_close


def _write_blockers(notes: list[dict[str, Any]], tier: str) -> str | None:
    """None when the pile has enough notes *and* enough characters to fill the plate."""
    bits: list[str] = []
    n_have, n_need = len(notes), write_floor_for(tier)
    c_have, c_need = usable_note_chars(notes), write_char_floor_for(tier)
    if n_have < n_need:
        bits.append(f"{n_have} notes is below the {n_need} needed")
    if c_have < c_need:
        bits.append(f"{c_have} note characters is below the {c_need} needed")
    if not bits:
        return None
    return " and ".join(bits) + f" to write a {_tier_key(tier)} page"


def _ground_notes(
    notes: list[dict[str, Any]],
    snippets: list[dict[str, Any]],
    *,
    name: str,
    state: str | None,
    country: str | None,
) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
    # Keep research registry ids intact. Renumbering here remapped S0020→P1 and wiped
    # every structured-research note after sticky (Jay Peak: 23 notes → 0).
    pile, _ = _drop_pages_about_other_places(
        snippets, name, state, country=country, renumber_ids=False
    )
    notes = _keep_grounded(notes, pile, resort_name=name)
    notes, errors = sanitize_notes(notes, name=name, snippets=pile)
    return dedupe_notes(notes), errors


def _research_view(snippets: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [
        {
            "id": s.get("id"),
            "source": s.get("source"),
            "title": s.get("title"),
            "url": s.get("url"),
            "read_in_full": bool(s.get("fetched")),
            "text": s.get("text"),
        }
        for s in snippets
    ]


def _merge_snippets(base: list[dict[str, Any]], extra: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Append research pages into the sticky pile without losing already-fetched bodies."""
    by_url = {
        str(s.get("url") or "").rstrip("/").lower(): s
        for s in base
        if str(s.get("url") or "").strip()
    }
    by_id = {str(s.get("id") or ""): s for s in base if s.get("id")}
    for row in extra:
        url = str(row.get("url") or "").rstrip("/").lower()
        sid = str(row.get("id") or "")
        if url and url in by_url:
            dest = by_url[url]
            if row.get("body") and not dest.get("body"):
                dest["body"] = row["body"]
                dest["fetched"] = True
            continue
        if sid and sid in by_id:
            continue
        base.append(row)
        if url:
            by_url[url] = row
        if sid:
            by_id[sid] = row
    return base


def _run_structured_research(
    *,
    name: str,
    state: str | None,
    country: str | None,
    base_url: str,
    search_model: str,
    num_ctx: int,
    timeout: float,
    use_ddg: bool,
    searxng_url: str | None,
    seed_official_url: str | None,
    winter_sports_id: str | None,
    checkpoint: CheckpointCallback | None,
    region_seed_urls: list[str] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any], list[dict[str, Any]], dict[str, Any]]:
    """Official-site-first harvest. Returns notes, key_points, snippets, timing blob."""
    from .research import make_llm, run_research

    started = time.time()
    result = run_research(
        name=name,
        state=state,
        country=country,
        llm=make_llm(base_url, search_model, num_ctx, timeout),
        cache_dir=cache_root() / "research",
        seed_official_url=seed_official_url,
        winter_sports_id=winter_sports_id,
        searxng_url=searxng_url,
        use_ddg=use_ddg,
        region_seed_urls=region_seed_urls,
    )
    notes = result.to_notes()
    key_points = result.to_key_points()
    snippets = result.snippets()
    timing = {
        "structured_research": round(time.time() - started, 2),
        "verified_count": result.verified_count(),
        "gaps": result.gaps(),
        "official_domain": result.entity.official_domain,
    }
    if checkpoint is not None:
        checkpoint(
            "structured_research",
            {
                "notes": notes,
                "key_points": key_points,
                "entity": result.entity.to_dict(),
                "verified_count": result.verified_count(),
                "gaps": result.gaps(),
            },
        )
    print(
        f"search: structured research → {len(notes)} notes, "
        f"domain={result.entity.official_domain or 'none'}, "
        f"gaps={','.join(result.gaps()) or 'none'}",
        file=sys.stderr,
        flush=True,
    )
    return notes, key_points, snippets, timing


def run_passes(
    *,
    resort_label: str,
    snippets: list[dict[str, Any]],
    tier: str,
    base_url: str,
    model: str,
    num_ctx: int,
    timeout: float,
    snippet_limit: int,
    name: str,
    state: str | None,
    country: str | None,
    use_ddg: bool,
    search_model: str | None = None,
    writer_model: str | None = None,
    critic_model: str | None = None,
    search_only: bool = False,
    checkpoint: CheckpointCallback | None = None,
    winter_sports_id: str | None = None,
    structured_research: bool = True,
    seed_official_url: str | None = None,
    searxng_url: str | None = None,
    region_seed_urls: list[str] | None = None,
    latitude: float | None = None,
    longitude: float | None = None,
) -> dict[str, Any]:
    search_model = search_model or model
    writer_model = writer_model or model
    use_llm_critic = bool(critic_model) and critic_model not in {"deterministic", "none"}
    critic_label = critic_model if use_llm_critic else "deterministic"
    print(
        f"models search={search_model} writer={writer_model} critic={critic_label}",
        file=sys.stderr,
        flush=True,
    )
    placeholder, why = is_placeholder_name(name)
    if placeholder:
        return {
            "resort_label": resort_label,
            "tier": _tier_key(tier),
            "status": "skipped",
            "error": why,
            "ok": False,
            "notes": [],
            "validation_errors": [{"topic": "name", "reason": why, "text": name}],
            "short_reason": None,
            "unused_notes": [],
        }
    fact_min = fact_min_for(tier)
    char_target = note_char_target(tier)
    note_floor = write_floor_for(tier)
    char_floor = write_char_floor_for(tier)
    stage_timings: dict[str, float] = {}
    validation_errors: list[dict[str, str]] = []
    snippets_dropped = 0
    limit = max(snippet_limit, TIER_SNIPPETS.get(_tier_key(tier), 10))
    search_ctx = max(num_ctx, TIER_SEARCH_CTX.get(_tier_key(tier), 8192))
    notes: list[dict[str, Any]] = []
    key_points: dict[str, Any] = {}
    trimmed: list[dict[str, Any]] = []
    mined: set[str] = set()
    attempts = 0
    windows_read = 0
    sticky_seconds = 0.0
    topup_seconds = 0.0
    print_tier = _tier_key(tier)
    if structured_research:
        try:
            research_notes, research_points, research_snips, research_timing = _run_structured_research(
                name=name,
                state=state,
                country=country,
                base_url=base_url,
                search_model=search_model or model,
                num_ctx=search_ctx,
                timeout=timeout,
                use_ddg=use_ddg,
                searxng_url=searxng_url,
                seed_official_url=seed_official_url,
                winter_sports_id=winter_sports_id,
                checkpoint=checkpoint,
                region_seed_urls=region_seed_urls,
            )
            stage_timings.update({k: v for k, v in research_timing.items() if isinstance(v, (int, float))})
            stage_timings["research_verified"] = research_timing.get("verified_count", 0)
            notes.extend(research_notes)
            if isinstance(research_points, dict):
                key_points.update({k: v for k, v in research_points.items() if v})
            _merge_snippets(snippets, research_snips)
        except Exception as exc:
            print(f"search: structured research failed ({exc}); falling back to sticky search", file=sys.stderr, flush=True)
            validation_errors.append({"topic": "structured_research", "reason": str(exc), "text": ""})
    # Secondary pile: ski magazines / snow-news. Official pages stay primary for hours and
    # prices; these fill ownership, lift, pass, and season-date gaps the resort site buries.
    try:
        from .publications import gather_publication_snippets

        pub_started = time.time()
        pub_snips = gather_publication_snippets(
            name=name,
            state=state,
            country=country,
            winter_sports_id=winter_sports_id,
            log=lambda m: print(m, file=sys.stderr, flush=True),
        )
        if pub_snips:
            _merge_snippets(snippets, pub_snips)
            print(
                f"search: publications → {len(pub_snips)} articles "
                f"({round(time.time() - pub_started, 1)}s)",
                file=sys.stderr,
                flush=True,
            )
        stage_timings["publications"] = round(time.time() - pub_started, 2)
        stage_timings["publication_articles"] = len(pub_snips)
    except Exception as exc:
        print(f"search: publications skipped ({exc})", file=sys.stderr, flush=True)
        validation_errors.append({"topic": "publications", "reason": str(exc), "text": ""})
    if not bedrock.format_snippets_for_prompt(snippets) and not notes:
        raise RuntimeError("No research snippets.")
    # Region pantry already paid for discovery. One ladder rung + lean stickies.
    pantry_lean = bool(region_seed_urls)
    ladder = (print_tier,) if pantry_lean else search_ladder_for(print_tier)
    # The first pass reads the resort site and the shared sites. If that pile is
    # still short of the plate, search for the missing pages.
    for search_tier in ladder:
        page_limit = TIER_PAGES.get(search_tier, 4)
        still_short = len(notes) < note_floor or note_chars(notes) < char_target
        if still_short:
            mode = "lean" if pantry_lean else "full"
            print(
                f"search: sticky-question pass ({search_tier} intensity, print {print_tier}, {mode})",
                file=sys.stderr,
                flush=True,
            )
            started = time.time()
            trimmed, notes, more_points, dropped = run_sticky_search(
                snippets,
                resort_label=resort_label,
                name=name,
                state=state,
                country=country,
                tier=search_tier,
                base_url=base_url,
                model=search_model,
                num_ctx=search_ctx,
                timeout=timeout,
                use_ddg=use_ddg,
                page_limit=page_limit,
                char_target=char_target,
                checkpoint=checkpoint,
                existing_notes=notes,
                lean=pantry_lean,
            )
            sticky_seconds += time.time() - started
            snippets_dropped += dropped
            if isinstance(more_points, dict) and more_points:
                key_points.update(more_points)
            notes, sticky_errors = _ground_notes(
                notes, snippets, name=name, state=state, country=country
            )
            validation_errors.extend(sticky_errors)
            print(
                f"    sticky_search {search_tier}: {len(notes)} notes, "
                f"{note_chars(notes)} note characters",
                file=sys.stderr,
                flush=True,
            )
        if len(notes) >= note_floor and note_chars(notes) >= char_target:
            break
        if pantry_lean and len(notes) >= note_floor and note_chars(notes) >= char_floor:
            # Only skip top-up when the pile can already feed a real page.
            print(
                "search: top-up skipped (region pantry); pile already write-ready",
                file=sys.stderr,
                flush=True,
            )
            break
        if pantry_lean:
            print(
                "search: pantry lean but pile still thin; running top-up",
                file=sys.stderr,
                flush=True,
            )
        started = time.time()
        notes, att, topup_errors, win, mined = top_up_notes(
            notes,
            snippets,
            resort_label=resort_label,
            name=name,
            state=state,
            country=country,
            tier=print_tier,
            base_url=base_url,
            model=search_model,
            num_ctx=search_ctx,
            timeout=timeout,
            page_limit=page_limit,
            use_ddg=use_ddg,
            gap_topics=_gap_topics,
            checkpoint=checkpoint,
            mined=mined,
        )
        topup_seconds += time.time() - started
        attempts += att
        windows_read += win
        validation_errors.extend(topup_errors)
        if len(notes) >= note_floor and note_chars(notes) >= char_target:
            break
    if (
        not pantry_lean
        and print_tier == "large"
        and (len(notes) < note_floor or note_chars(notes) < char_floor)
    ):
        print(
            f"search: large extra pass (+{LARGE_EXTRA_NOTES} notes / +{LARGE_EXTRA_WINDOWS} windows)",
            file=sys.stderr,
            flush=True,
        )
        started = time.time()
        notes, att, topup_errors, win, mined = top_up_notes(
            notes,
            snippets,
            resort_label=resort_label,
            name=name,
            state=state,
            country=country,
            tier=print_tier,
            base_url=base_url,
            model=search_model,
            num_ctx=search_ctx,
            timeout=timeout,
            page_limit=TIER_PAGES.get("large", 12),
            use_ddg=use_ddg,
            gap_topics=_gap_topics,
            checkpoint=checkpoint,
            mined=mined,
            extra_windows=LARGE_EXTRA_WINDOWS,
            extra_note_goal=LARGE_EXTRA_NOTES,
        )
        topup_seconds += time.time() - started
        attempts += att
        windows_read += win
        validation_errors.extend(topup_errors)
    if not pantry_lean and _near_miss(notes, tier):
        # One more bounded, gap-targeted pass: a pile one or two notes short of the floor
        # should not fail the whole page when a few windows would close it.
        print(
            f"search: near miss ({len(notes)}/{write_floor_for(tier)} notes, "
            f"{usable_note_chars(notes)}/{write_char_floor_for(tier)} chars); one more targeted top-up",
            file=sys.stderr,
            flush=True,
        )
        started = time.time()
        notes, att, topup_errors, win, mined = top_up_notes(
            notes,
            snippets,
            resort_label=resort_label,
            name=name,
            state=state,
            country=country,
            tier=print_tier,
            base_url=base_url,
            model=search_model,
            num_ctx=search_ctx,
            timeout=timeout,
            page_limit=TIER_PAGES.get(print_tier, 4),
            use_ddg=use_ddg,
            gap_topics=_gap_topics,
            checkpoint=checkpoint,
            mined=mined,
            extra_note_goal=NEAR_MISS_NOTE_GOAL,
            max_windows=NEAR_MISS_WINDOWS,
        )
        topup_seconds += time.time() - started
        attempts += att
        windows_read += win
        validation_errors.extend(topup_errors)
        stage_timings["near_miss_top_up"] = round(time.time() - started, 2)
    if not pantry_lean:
        # Rentals and lessons are core revenue services at almost every ski
        # area, but a news-rich pile can fill every floor without ever
        # establishing either. One bounded, amenity-targeted round closes
        # that gap with real evidence before the prior in filter_row applies.
        amenity_flags = extract_filters(notes=notes, snippets=snippets, key_points=key_points)
        # High-value columns trigger the round; childcare/nordic/tubing/
        # glacier join as search topics whenever it runs (and via normal
        # top-up gaps otherwise), keeping the walker cost bounded.
        amenity_missing = [
            key
            for key in ("ski_rentals", "ski_instructors", "terrain_park", "snowmaking", "night_skiing")
            if amenity_flags[key]["value"] is None
        ]
        if amenity_missing:
            print(
                f"search: amenity check ({', '.join(amenity_missing)} unestablished); "
                "one targeted top-up round",
                file=sys.stderr,
                flush=True,
            )
            started = time.time()
            notes, att, topup_errors, win, mined = top_up_notes(
                notes,
                snippets,
                resort_label=resort_label,
                name=name,
                state=state,
                country=country,
                tier=print_tier,
                base_url=base_url,
                model=search_model,
                num_ctx=search_ctx,
                timeout=timeout,
                page_limit=TIER_PAGES.get(print_tier, 4),
                use_ddg=use_ddg,
                gap_topics=_gap_topics,
                checkpoint=checkpoint,
                mined=mined,
                max_windows=8,
                force_amenity_search=True,
            )
            attempts += att
            windows_read += win
            validation_errors.extend(topup_errors)
            stage_timings["amenity_top_up"] = round(time.time() - started, 2)
    stage_timings["sticky_search"] = round(sticky_seconds, 2)
    stage_timings["top_up"] = round(topup_seconds, 2)
    stage_timings["top_up_windows"] = windows_read
    page_limit = TIER_PAGES.get(print_tier, 4)
    if windows_read or attempts or not trimmed:
        trimmed, more_dropped = _select_snippets(
            snippets, limit=max(8, page_limit), chars=650, name=name, state=state, country=country
        )
        snippets_dropped += more_dropped
    gaps = _gap_topics(notes)
    if checkpoint is not None:
        checkpoint(
            "search_complete",
            {
                "search_fact_min": fact_min,
                "search_fact_count": len(notes),
                "search_color_count": len(_color_notes(notes)),
                "search_gaps": gaps,
                "notes": notes,
                "key_points": key_points,
                "validation_errors": validation_errors,
                "snippets_dropped": snippets_dropped,
            },
        )
    key_points = compact_key_points(assemble_key_points(notes, key_points, snippets, name))
    notes = inject_fact_notes(notes, key_points, winter_sports_id=winter_sports_id)
    notes, key_points, sanity_report = apply_grounded_sanity(
        notes=notes,
        key_points=key_points,
        name=name,
        state=state,
        country=country,
        winter_sports_id=winter_sports_id,
        latitude=latitude,
        longitude=longitude,
    )
    if sanity_report.get("dropped_notes") or sanity_report.get("dropped_fields"):
        print(
            f"  grounded sanity: dropped {len(sanity_report.get('dropped_notes') or [])} notes, "
            f"{len(sanity_report.get('dropped_fields') or [])} fields",
            file=sys.stderr,
            flush=True,
        )
    brief = page_brief(notes, name=name, key_points=key_points, winter_sports_id=winter_sports_id)
    page_notes = writing_notes(notes, key_points)
    body_notes = story_notes(page_notes)
    filters = filter_row(
        resort=resort_label,
        tier=_tier_key(tier),
        country=country,
        state=state,
        winter_sports_id=winter_sports_id,
        notes=notes,
        snippets=snippets,
        key_points=key_points,
    )
    # Soft floor: still write from a thin pile. 1–3 writer calls beat an empty atlas row.
    blockers = _write_blockers(notes, tier)
    thin_write = bool(blockers)
    if thin_write and not page_notes and not notes:
        return {
            "resort_label": resort_label,
            "tier": _tier_key(tier),
            "status": "insufficient_data",
            "error": f"{blockers} after {attempts} extra searches",
            "ok": False,
            "layout_goal": {
                "paragraphs": list(bedrock.copy_goal_for_tier(tier).paragraphs),
                "lines": list(bedrock.copy_goal_for_tier(tier).lines),
                "characters": list(bedrock.copy_goal_for_tier(tier).characters),
            },
            "models": {
                "search": search_model,
                "outline": search_model,
                "writer": writer_model,
                "critic": critic_label,
                "editor": writer_model,
            },
            "host": base_url,
            "search_fact_min": fact_min,
            "search_fact_count": len(notes),
            "search_color_count": len(_color_notes(notes)),
            "search_gaps": gaps,
            "search_attempts": attempts,
            "notes": notes,
            "writing_notes": page_notes,
            "page_brief": brief,
            "key_points": key_points,
            "validation_errors": validation_errors,
            "snippets_dropped": snippets_dropped,
            "stage_timings": stage_timings,
            "short_reason": None,
            "unused_notes": [],
            "filters": filters,
            "sanity": sanity_report,
            "snippets": _research_view(trimmed),
        }
    if thin_write:
        print(
            f"write: thin pile ({blockers}); drafting anyway from {len(page_notes) or len(notes)} notes",
            file=sys.stderr,
            flush=True,
        )
    if search_only:
        return {
            "resort_label": resort_label,
            "tier": tier,
            "status": "complete",
            "ok": True,
            "model": search_model,
            "host": base_url,
            "search_fact_min": fact_min,
            "search_fact_count": len(notes),
            "search_color_count": len(_color_notes(notes)),
            "search_gaps": gaps,
            "search_attempts": attempts,
            "validation_errors": validation_errors,
            "snippets_dropped": snippets_dropped,
            "stage_timings": stage_timings,
            "short_reason": None,
            "unused_notes": [],
            "filters": filters,
            "sanity": sanity_report,
            "notes": notes,
            "writing_notes": page_notes,
            "page_brief": brief,
            "key_points": key_points,
            "snippets": [
                {
                    "id": s.get("id"),
                    "source": s.get("source"),
                    "title": s.get("title"),
                    "url": s.get("url"),
                    "read_in_full": bool(s.get("fetched")),
                    "text": s.get("text"),
                }
                for s in trimmed
            ],
        }
    print("outline: starting", file=sys.stderr, flush=True)
    goal = bedrock.copy_goal_for_tier(tier)
    # Five story parts, never more beats than the print plate can hold.
    beat_cap = min(5, TIER_BEATS.get(_tier_key(tier), 5), int(goal.paragraphs[1]))
    page_ctx = num_ctx
    if _tier_key(tier) == "large":
        # Twice the print size is about 16,000 characters of notes. 8192 tokens clips that pile.
        page_ctx = max(num_ctx, 12288)
    elif _tier_key(tier) == "medium":
        page_ctx = max(num_ctx, 8192)
    started = time.time()
    angle = visitor_angle(tier, winter_sports_id=winter_sports_id, resort_label=resort_label, brief=brief)
    beats = outline_beats(
        body_notes,
        resort_label=resort_label,
        beat_cap=beat_cap,
        base_url=base_url,
        model=search_model,
        num_ctx=page_ctx,
        timeout=timeout,
        brief=brief,
        angle=angle,
        tier=tier,
    )
    if not beats:
        beats = default_visitor_beats(brief or "", beat_cap, angle=angle)
    stage_timings["outline"] = round(time.time() - started, 2)
    if checkpoint is not None:
        checkpoint("outline_complete", {"outline": beats, "visitor_angle": angle})
    print("write: starting", file=sys.stderr, flush=True)
    started = time.time()
    draft = produce_draft(
        body_notes,
        beats,
        resort_label=resort_label,
        tier=tier,
        base_url=base_url,
        model=writer_model,
        num_ctx=page_ctx,
        timeout=timeout,
        name=name,
        brief=brief,
        angle=angle,
    )
    if not draft.strip():
        draft = write_draft(
            body_notes,
            beats,
            resort_label=resort_label,
            tier=tier,
            base_url=base_url,
            model=writer_model,
            num_ctx=page_ctx,
            timeout=timeout,
            brief=brief,
            angle=angle,
        )
    draft = finish_prose(draft, body_notes, name=name, country=country, state=state, tier=tier)
    stage_timings["draft"] = round(time.time() - started, 2)
    if checkpoint is not None:
        checkpoint("draft_complete", {"draft": draft})
    print("critique: starting", file=sys.stderr, flush=True)
    started = time.time()
    critique = critique_for_draft(
        draft,
        body_notes,
        tier=tier,
        name=name,
        country=country,
        state=state,
        base_url=base_url,
        model=critic_model,
        num_ctx=page_ctx,
        timeout=timeout,
        use_llm=use_llm_critic,
        winter_sports_id=winter_sports_id,
        latitude=latitude,
        longitude=longitude,
        key_points=key_points,
        verify_model=writer_model,
    )
    critique["fixes"] = list(critique.get("fixes") or []) + _reader_fixes(draft, body_notes, name)
    critique["sanity"] = sanity_report
    stage_timings["critique"] = round(time.time() - started, 2)
    if checkpoint is not None:
        checkpoint("critique_complete", {"critique": critique})
    started = time.time()
    if critique.get("fixes"):
        final = edit_draft(
            draft,
            body_notes,
            critique,
            resort_label=resort_label,
            tier=tier,
            base_url=base_url,
            model=writer_model,
            num_ctx=page_ctx,
            timeout=timeout,
        )
    else:
        final = draft
    final = finish_prose(final, body_notes, name=name, country=country, state=state, tier=tier)
    # Rewrite is a full extra model call. Skip unless the plate is still short/broken.
    needs_rewrite = bool(critique.get("fixes"))
    if needs_rewrite:
        print("rewrite: starting", file=sys.stderr, flush=True)
        started_rewrite = time.time()
        rewritten = rewrite_draft(
            final,
            body_notes,
            beats,
            resort_label=resort_label,
            tier=tier,
            base_url=base_url,
            model=writer_model,
            num_ctx=page_ctx,
            timeout=timeout,
            brief=brief,
            angle=angle,
        )
        rewritten = finish_prose(rewritten, body_notes, name=name, country=country, state=state, tier=tier)
        stage_timings["rewrite"] = round(time.time() - started_rewrite, 2)
        if checkpoint is not None:
            checkpoint("rewrite_complete", {"rewrite": rewritten})
    else:
        print("rewrite: skipped (draft already meets plate)", file=sys.stderr, flush=True)
        stage_timings["rewrite"] = 0.0
        rewritten = final
    print("length: starting", file=sys.stderr, flush=True)
    final, short_reason, leftover = length_control_loop(
        final,
        body_notes,
        resort_label=resort_label,
        tier=tier,
        base_url=base_url,
        model=writer_model,
        num_ctx=page_ctx,
        timeout=timeout,
    )
    final = finish_prose(final, body_notes, name=name, country=country, state=state, tier=tier)
    if short_reason_for(final, body_notes, tier) is None:
        short_reason = None
    else:
        short_reason = short_reason or short_reason_for(final, body_notes, tier)
    print("humanize: starting", file=sys.stderr, flush=True)
    started_h = time.time()
    final = humanize_draft(
        final,
        body_notes,
        resort_label=resort_label,
        tier=tier,
        base_url=base_url,
        model=writer_model,
        num_ctx=page_ctx,
        timeout=timeout,
        angle=angle,
    )
    final = finish_prose(final, body_notes, name=name, country=country, state=state, tier=tier)
    stage_timings["humanize"] = round(time.time() - started_h, 2)
    # Day tickets / pass products sit in a dated aside so body prose stays a story.
    final = attach_tickets_aside(final, page_notes, key_points)
    leftover = unused_notes(final, body_notes)
    stage_timings["edit"] = round(time.time() - started, 2)
    if checkpoint is not None:
        checkpoint("extend_complete", {"final": final, "short_reason": short_reason})
    measured = bedrock.measure_copy(final, tier)
    if thin_write and not short_reason:
        short_reason = f"thin_source: {blockers}"
    result = {
        "resort_label": resort_label,
        "tier": _tier_key(tier),
        "status": "thin_complete" if thin_write else "complete",
        "ok": True,
        "thin_write": thin_write,
        "layout_goal": {
            "paragraphs": list(goal.paragraphs),
            "lines": list(goal.lines),
            "characters": list(goal.characters),
        },
        "model": model,
        "models": {
            "search": search_model,
            "outline": search_model,
            "writer": writer_model,
            "critic": critic_label,
            "editor": writer_model,
        },
        "host": base_url,
        "search_fact_min": fact_min,
        "search_fact_count": len(notes),
        "search_color_count": len(_color_notes(notes)),
        "search_gaps": gaps,
        "search_attempts": attempts,
        "notes": notes,
        "writing_notes": page_notes,
        "page_brief": brief,
        "key_points": key_points,
        "outline": beats,
        "visitor_angle": angle,
        "draft": draft,
        "critique": critique,
        "sanity": sanity_report,
        "rewrite": rewritten,
        "final": final,
        "final_word_count": measured["words"],
        "final_char_count": measured["characters"],
        "final_line_count": measured["lines"],
        "final_paragraph_count": measured["paragraphs"],
        "short_reason": short_reason,
        "unused_notes": [item.get("text") for item in leftover],
        "validation_errors": validation_errors,
        "snippets_dropped": snippets_dropped,
        "stage_timings": stage_timings,
        "filters": filters,
        "snippets": [
            {
                    "id": s.get("id"),
                    "source": s.get("source"),
                    "title": s.get("title"),
                    "url": s.get("url"),
                    "read_in_full": bool(s.get("fetched")),
                }
            for s in trimmed
        ],
    }
    if checkpoint is not None:
        checkpoint("complete", result)
    return result


def key_point_record(result: dict[str, Any], *, winter_sports_id: str | None, page_id: str | None) -> dict[str, Any]:
    return {
        "winterSportsId": winter_sports_id,
        "pageId": page_id,
        "resort": result.get("resort_label"),
        "tier": result.get("tier"),
        "key_points": result.get("key_points") or {},
        "filters": result.get("filters") or {},
    }
