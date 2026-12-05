"""Once-per-region web search. Per-resort research only fills gaps from this pantry + the official site."""
from __future__ import annotations

import json
import re
import time
from pathlib import Path
from typing import Any, Callable

from .config import cache_root, output_path
from .sources import default_search, http_get, jina_get

LogFn = Callable[[str], None]


def region_queries(state: str) -> list[str]:
    place = state.strip()
    return [
        f'"{place}" ski resorts list',
        f'"{place}" ski areas trails lifts elevation',
        f'"{place}" ski resort map resorts',
        f"Indy Pass {place} resorts",
        f"Ikon Pass {place} resorts",
        f"Epic Pass {place} resorts",
        f'"{place}" ski resort lift tickets prices',
        f'"{place}" ski association resorts',
        f'site:onthesnow.com {place} ski resorts',
        f'"{place}" ski resorts snowmaking night skiing',
        f'Wikipedia ski areas in {place}',
        f'"{place}" ski resorts owned operated',
    ]


def pantry_path(state: str) -> Path:
    slug = re.sub(r"[^a-z0-9]+", "_", state.strip().lower()).strip("_") or "region"
    return output_path("ollama_resort_copy", f"region_pantry_{slug}.json")


def build_region_pantry(
    *,
    state: str,
    searxng_url: str | None,
    use_ddg: bool = False,
    max_results: int = 8,
    max_fetches: int = 28,
    log: LogFn | None = None,
) -> dict[str, Any]:
    """Search the region once, fetch top pages once, save a shared pantry for every resort."""
    emit = log or (lambda m: print(m, flush=True))
    path = pantry_path(state)
    if path.is_file():
        try:
            existing = json.loads(path.read_text(encoding="utf-8"))
            if existing.get("state", "").lower() == state.lower() and existing.get("pages"):
                age_h = (time.time() - float(existing.get("built_at") or 0)) / 3600.0
                if age_h < 72 and len(existing.get("pages") or []) >= 8:
                    emit(f"region: reusing pantry {path.name} ({len(existing['pages'])} pages, {age_h:.1f}h old)")
                    return existing
        except (OSError, json.JSONDecodeError, TypeError, ValueError):
            pass

    search = default_search(searxng_url=searxng_url, use_ddg=use_ddg)
    emit(f"region: searching {state} once ({len(region_queries(state))} queries)")
    seen_urls: dict[str, dict[str, Any]] = {}
    queries_run: list[str] = []
    for query in region_queries(state):
        queries_run.append(query)
        rows = search(query, max_results) or []
        emit(f"  region search: {query!r} -> {len(rows)} hits")
        for rank, row in enumerate(rows, start=1):
            url = str(row.get("url") or "").strip()
            if not url or url in seen_urls:
                continue
            seen_urls[url] = {
                "url": url,
                "title": str(row.get("title") or "").strip(),
                "snippet": str(row.get("snippet") or row.get("text") or "").strip(),
                "query": query,
                "rank": rank,
            }

    pages: list[dict[str, Any]] = []
    fetch_dir = cache_root() / "region_pantry" / re.sub(r"[^a-z0-9]+", "_", state.lower()).strip("_")
    fetch_dir.mkdir(parents=True, exist_ok=True)
    for index, meta in enumerate(seen_urls.values()):
        if index >= max_fetches:
            break
        url = meta["url"]
        how = "direct"
        try:
            result = http_get(url, 18.0)
        except Exception as exc:  # noqa: BLE001
            emit(f"  region fetch fail {url}: {exc}")
            continue
        plain_status = result.status_code
        body = (result.body or "")[:80000]
        if plain_status != 200 or len(body.strip()) < 200:
            # Bot walls (TripAdvisor/Snowpak/Wikipedia…): Jina Reader often still returns text.
            jina = jina_get(url, timeout=25.0)
            jbody = (jina.body or "").strip()
            if jbody and len(jbody) >= 200 and not jina.error:
                body = jbody[:80000]
                result = jina
                how = "jina"
                emit(f"  region fetch jina {url} (plain status={plain_status} → {len(body)} chars)")
            else:
                emit(f"  region fetch skip {url} status={plain_status} chars={len(body)}")
                continue
        pages.append(
            {
                **meta,
                "status": result.status_code or 200,
                "final_url": result.final_url or url,
                "text": body,
                "chars": len(body),
                "fetch_how": how,
            }
        )
        emit(f"  region fetch ok {url} via {how} ({len(body)} chars)")

    pantry = {
        "state": state,
        "built_at": time.time(),
        "queries": queries_run,
        "hit_urls": list(seen_urls.keys()),
        "pages": pages,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(pantry, ensure_ascii=False) + "\n", encoding="utf-8")
    emit(f"region: pantry saved {path} ({len(pages)} pages)")
    return pantry


def seed_urls_for_resort(pantry: dict[str, Any], name: str, *, limit: int = 14) -> list[str]:
    """Prefer pages that mention this resort; always keep a few region-wide list pages."""
    needles = [n for n in re.split(r"\W+", name.lower()) if len(n) >= 3]
    scored: list[tuple[int, str]] = []
    for page in pantry.get("pages") or []:
        url = str(page.get("final_url") or page.get("url") or "").strip()
        if not url:
            continue
        blob = f"{page.get('title') or ''} {page.get('snippet') or ''} {(page.get('text') or '')[:12000]}".lower()
        hits = sum(1 for n in needles if n in blob)
        # Region list / association pages help every resort a little.
        bonus = 1 if any(w in blob for w in ("ski resort", "ski area", "trail", "lift")) else 0
        score = hits * 3 + bonus
        if score > 0:
            scored.append((score, url))
    scored.sort(key=lambda x: (-x[0], x[1]))
    out: list[str] = []
    for _score, url in scored:
        if url not in out:
            out.append(url)
        if len(out) >= limit:
            break
    return out
