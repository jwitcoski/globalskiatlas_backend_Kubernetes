"""Canonical entity record, official-domain discovery, and per-source relevance decisions."""
from __future__ import annotations

import re
import unicodedata
from dataclasses import asdict, dataclass, field
from typing import Any, Callable

from .sources import DIRECTORY_HOSTS, NO_FETCH_HOSTS, SourceRegistry, host_in, host_of, is_search_junk_url

# Hosts that publish pass-product information. A page here is evidence only for pass affiliation.
PASS_PROVIDERS: dict[str, str] = {
    "epic": "epicpass.com",
    "ikon": "ikonpass.com",
    "indy": "indyskipass.com",
    "mountain collective": "mountaincollective.com",
    "powder alliance": "powderalliance.com",
    "peak pass": "peakresorts.com",
    "rcr rockies": "skircr.com",
    "magic pass": "magicpass.ch",
    "skistar": "skistar.com",
    "niseko united": "niseko.ne.jp",
    "snow card tirol": "snowcard.tirol.at",
    "new england pass": "newenglandpass.com",
    "hakuba valley": "hakubavalley.com",
    "snow triple play": "bigsnowamericandream.com",
    "ski california gold": "skicalifornia.org",
    "skiwelt wintercard": "skiwelt.at",
    "superskirama": "skirama.it",
    "mont blanc unlimited": "chamonixskipasses.com",
    "x6+": "world.nol.com",
}

SKI_TERMS = re.compile(r"\b(?:ski|skiing|snowboard\w*|snow|slopes?|lifts?|trails?|resort|terrain|mountain)\b", re.IGNORECASE)

# "Massanutten Military Academy" is not "Massanutten Resort". These follow the resort name directly.
NAMESAKE_SUFFIX = (
    "military academy", "academy", "school", "high school", "elementary", "college", "university", "church",
    "hospital", "cemetery", "library", "township", "county", "river", "creek", "brewery", "bank", "fire department",
    "regional library", "park authority", "story",
)

# Optional per-resort seeds. Discovery adds more at run time.
SEED_NAMESAKES: dict[str, tuple[str, ...]] = {
    "massanutten": ("Massanutten Military Academy", "Massanutten Mountain", "Massanutten Regional Library"),
}

PLACE_PAGE = re.compile(r"census-designated place|unincorporated community|\bis a (?:town|city|village|county)\b", re.IGNORECASE)

US_STATES = {
    "alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR", "california": "CA", "colorado": "CO",
    "connecticut": "CT", "delaware": "DE", "florida": "FL", "georgia": "GA", "hawaii": "HI", "idaho": "ID",
    "illinois": "IL", "indiana": "IN", "iowa": "IA", "kansas": "KS", "kentucky": "KY", "louisiana": "LA",
    "maine": "ME", "maryland": "MD", "massachusetts": "MA", "michigan": "MI", "minnesota": "MN",
    "mississippi": "MS", "missouri": "MO", "montana": "MT", "nebraska": "NE", "nevada": "NV",
    "new hampshire": "NH", "new jersey": "NJ", "new mexico": "NM", "new york": "NY", "north carolina": "NC",
    "north dakota": "ND", "ohio": "OH", "oklahoma": "OK", "oregon": "OR", "pennsylvania": "PA",
    "rhode island": "RI", "south carolina": "SC", "south dakota": "SD", "tennessee": "TN", "texas": "TX",
    "utah": "UT", "vermont": "VT", "virginia": "VA", "washington": "WA", "west virginia": "WV",
    "wisconsin": "WI", "wyoming": "WY",
}

GENERIC_WORDS = frozenset(
    "ski area resort mountain mountains mount club snow hill hills valley peak ridge lake park the and of de la le "
    "recreation center centre winter basin bowl".split()
)


def squash(text: str) -> str:
    text = unicodedata.normalize("NFKD", text or "").encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "", text.lower())


def name_tokens(name: str) -> list[str]:
    """Distinctive words of the resort name."""
    return [t for t in re.findall(r"[a-z0-9]+", squash_keep_space(name)) if t not in GENERIC_WORDS and len(t) >= 4]


def squash_keep_space(text: str) -> str:
    return unicodedata.normalize("NFKD", text or "").encode("ascii", "ignore").decode().lower()


def mentions_name(text: str, name: str) -> bool:
    low = squash_keep_space(text)
    if squash(name) and squash(name) in squash(low):
        return True
    tokens = name_tokens(name)
    return bool(tokens) and all(t in low for t in tokens)


@dataclass
class EntityRecord:
    entity_id: str
    canonical_name: str
    entity_type: str
    geographic_region: str
    state: str | None = None
    country: str | None = None
    official_domain: str | None = None
    official_url: str | None = None
    official_source_id: str | None = None
    aliases: list[str] = field(default_factory=list)
    known_unrelated_namesakes: list[str] = field(default_factory=list)
    resolution_notes: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def make_entity_id(name: str, state: str | None, country: str | None) -> str:
    parts = (re.sub(r"[^a-z0-9]+", "-", squash_keep_space(p)).strip("-") for p in (name, state or "", country or ""))
    return "-".join(p for p in parts if p)


def new_entity(name: str, state: str | None, country: str | None) -> EntityRecord:
    region = ", ".join(p for p in (state, country) if p)
    aliases = [name]
    if not re.search(r"\b(?:resort|ski area|mountain)\b", name, re.IGNORECASE):
        aliases.append(f"{name} Resort")
    seeds = [n for key, vals in SEED_NAMESAKES.items() if key in squash_keep_space(name) for n in vals]
    return EntityRecord(
        entity_id=make_entity_id(name, state, country),
        canonical_name=name,
        entity_type="ski_resort",
        geographic_region=region,
        state=state,
        country=country,
        aliases=aliases,
        known_unrelated_namesakes=list(dict.fromkeys(seeds)),
    )


def _suffix_hit(entity: EntityRecord, text: str) -> str | None:
    low = squash_keep_space(text)
    base = re.escape(squash_keep_space(entity.canonical_name).strip())
    m = re.search(rf"{base}\s+(?:{'|'.join(NAMESAKE_SUFFIX)})\b", low)
    return m.group(0) if m else None


def note_namesake(entity: EntityRecord, title: str, url: str = "") -> str | None:
    """Record an unrelated namesake seen in a result title or URL so later results are rejected quickly."""
    hit = _suffix_hit(entity, f"{title} {url.replace('_', ' ').replace('-', ' ')}")
    if hit and not any(hit == squash_keep_space(n) for n in entity.known_unrelated_namesakes):
        entity.known_unrelated_namesakes.append(hit.title())
    return hit


def _state_mentioned(entity: EntityRecord, text: str) -> bool:
    if not entity.state:
        return True
    low = text.lower()
    state = entity.state.lower()
    if state in low:
        return True
    abbr = US_STATES.get(state)
    return bool(abbr and re.search(rf"\b{abbr}\b", text))


def assess_source(entity: EntityRecord, rec: dict[str, Any]) -> dict[str, Any]:
    """Relevance decision for one fetched page: official, provider, entity, regional, namesake, unrelated.

    Deliberately not a title-name filter: official pages whose titles omit the resort name pass on host,
    and pass-provider pages pass as provider evidence.
    """
    url = rec.get("final_url") or rec.get("url") or ""
    host = host_of(url)
    title = rec.get("title") or ""
    text = rec.get("text") or ""
    lead = text[:600]
    if host_in(host, entity.official_domain):
        return _decision(rec, "official", "official", "host matches verified official domain")
    for provider, domain in PASS_PROVIDERS.items():
        if host_in(host, domain):
            return _decision(rec, "pass_provider", "provider", f"pass provider {provider}")
    if rec.get("fetch_status") != "ok":
        return _decision(rec, "unclassified", "unusable", f"fetch status {rec.get('fetch_status')}")
    typed = _third_party_type(host)
    head = f"{title} {url}".replace("_", " ").replace("-", " ")
    for namesake in entity.known_unrelated_namesakes:
        if squash(namesake) and squash(namesake) in squash(head + " " + lead):
            return _decision(rec, typed, "namesake", f"matches known unrelated namesake '{namesake}'")
    if _suffix_hit(entity, head + " " + lead):
        note_namesake(entity, head)
        return _decision(rec, typed, "namesake", "title or lead names an unrelated entity sharing the resort name")
    named = mentions_name(f"{title} {text}", entity.canonical_name)
    ski = len(SKI_TERMS.findall(text[:4000]))
    if named and ski >= 3 and not PLACE_PAGE.search(lead):
        if _state_mentioned(entity, f"{title} {text}"):
            return _decision(rec, typed, "entity", "names the resort with ski content and matching region")
        return _decision(rec, typed, "unrelated", "names the resort but never mentions its region (possible namesake)")
    if named and PLACE_PAGE.search(lead):
        return _decision(rec, typed, "regional", "page describes the surrounding place, not the resort")
    region_hit = bool(entity.state and entity.state.lower() in text.lower())
    if region_hit and ski >= 3 and typed in {"tourism", "reputable_secondary"}:
        return _decision(rec, typed, "regional", "regional or tourism page without the resort name")
    return _decision(rec, typed, "unrelated", "does not describe this resort")


def _decision(rec: dict[str, Any], source_type: str, decision: str, reason: str) -> dict[str, Any]:
    rec["source_type"] = source_type
    rec["relevance"] = {"decision": decision, "reason": reason}
    return rec["relevance"]


def _third_party_type(host: str) -> str:
    if "wikipedia.org" in host:
        return "wikipedia"
    if any(d in host for d in DIRECTORY_HOSTS):
        return "directory"
    if re.search(r"visit|tourism|travel|vacation|explore|destination|countyva|\.gov$|chamber|\.va\.us", host):
        return "tourism"
    return "reputable_secondary"


SOURCE_TIER = {
    "official": 0, "pass_provider": 1, "tourism": 2, "reputable_secondary": 3, "wikipedia": 4, "directory": 5,
    "unclassified": 6,
}


# ----- Official-domain discovery ------------------------------------------------------------------------------

SearchFn = Callable[[str, int], list[dict[str, str]]]

# Section paths a curated official site usually has. Probed when the home page is a shell
# (promo takeover, cookie wall, booking widget) that never names the resort in its first 1500 chars,
# or when the homepage is blocked / connection-failed and we need another door in.
SEED_FALLBACK_PATHS = (
    "/about",
    "/winter",
    "/ski",
    "/the-mountain",
    "/lift-tickets",
    "/tickets",
    "/lift-tickets/",
    "/mountain-report",
    "/plan-your-trip",
    "/plan",
    "/the-mountain/",
    "/skiing",
    "/snow-report",
)

# Shop / town / condo hosts are real domains that share the resort name but are not the mountain site.
_WEAK_SUBDOMAIN = re.compile(
    r"^(?:estore|e-store|shop|store|cart|checkout|pay|billing|account|myaccount|secure|cdn|"
    r"town|village|condo|condos|realestate|realty|booking|reservations|lodging|hotel|hotels|"
    r"vacations|vacationrentals|rentals|webstore|giftcard|gift-cards)$",
    re.IGNORECASE,
)
_WEAK_APEX_SUFFIX = ("town", "village", "condo", "condos", "realestate", "chamber", "realty")

# Curated apex domains for resorts whose sheet/search seeds are flaky (bot wall, wrong door).
# Keys are squash(name) and common short forms; values are apex hosts without www.
_OFFICIAL_DOMAIN_ALIASES: dict[str, str] = {
    squash("Jack Frost"): "jfbb.com",
    squash("Jack Frost Mountain"): "jfbb.com",
    squash("Jack Frost Mountain Resort"): "jfbb.com",
    squash("Big Boulder"): "jfbb.com",
    squash("Big Boulder Ski Area"): "jfbb.com",
    squash("Attitash"): "attitash.com",
    squash("Attitash Mountain Resort"): "attitash.com",
    squash("Gunstock"): "gunstock.com",
    squash("Gunstock Recreation Area"): "gunstock.com",
    squash("Camelback"): "camelbackresort.com",
    squash("Camelback Mountain Resort"): "camelbackresort.com",
    squash("Seven Springs"): "7springs.com",
    squash("Seven Springs Mountain Resort"): "7springs.com",
    squash("Bear Creek"): "bcmountainresort.com",
    squash("Bear Creek Mountain Resort"): "bcmountainresort.com",
    squash("Tussey Mountain"): "tusseymountain.com",
    squash("Whitetail"): "skiwhitetail.com",
    squash("Whitetail Resort"): "skiwhitetail.com",
    squash("Liberty Mountain"): "libertymountainresort.com",
    squash("Roundtop"): "skiroundtop.com",
    squash("Roundtop Mountain Resort"): "skiroundtop.com",
    squash("Hidden Valley"): "hiddenvalleyresort.com",
    squash("Mad River Glen"): "madriverglen.com",
    squash("Wildcat"): "skiwildcat.com",
    squash("Wildcat Mountain"): "skiwildcat.com",
    squash("Ragged Mountain"): "raggedmountainresort.com",
    squash("Ragged Mountain Resort"): "raggedmountainresort.com",
    squash("Whaleback"): "whaleback.com",
    squash("Whaleback Mountain"): "whaleback.com",
    squash("Waterville Valley"): "waterville.com",
    squash("Loon Mountain"): "loonmtn.com",
    squash("Cannon Mountain"): "cannonmt.com",
    squash("Bretton Woods"): "brettonwoods.com",
    squash("Mount Sunapee"): "mountsunapee.com",
    squash("Pats Peak"): "patspeak.com",
    squash("Cranmore"): "cranmore.com",
    squash("Cranmore Mountain Resort"): "cranmore.com",
}

# Aliases that only apply in a given US state (shared names across states).
_STATE_ALIASES: dict[str, dict[str, str]] = {
    "pennsylvania": {
        squash("Blue Mountain"): "ski-blue.com",
        squash("Big Bear"): "bigbearpa.com",
        squash("Big Bear Ski Resort"): "bigbearpa.com",
    },
}


def lookup_official_alias(name: str, state: str | None = None) -> str | None:
    """Return a curated apex domain for this resort, if we have one."""
    sq = squash(name)
    if state:
        state_map = _STATE_ALIASES.get(state.lower().strip())
        if state_map and sq in state_map:
            return state_map[sq]
    if sq in _OFFICIAL_DOMAIN_ALIASES:
        return _OFFICIAL_DOMAIN_ALIASES[sq]
    for drop in (
        "skiresort", "skiarea", "skislopes", "mountainresort", "recreationarea",
        "resort", "mountain", "ski",
    ):
        if sq.endswith(drop):
            stem = sq[: -len(drop)]
            if state:
                state_map = _STATE_ALIASES.get(state.lower().strip()) or {}
                if stem in state_map:
                    return state_map[stem]
            if stem in _OFFICIAL_DOMAIN_ALIASES:
                return _OFFICIAL_DOMAIN_ALIASES[stem]
    return None


def weak_official_host(host: str) -> bool:
    """Ticket shops, condo villages, and town sites that share the resort name."""
    host = (host or "").lower().removeprefix("www.")
    if not host:
        return True
    labels = host.split(".")
    if len(labels) >= 3 and _WEAK_SUBDOMAIN.match(labels[0] or ""):
        return True
    apex_label = labels[0] if labels else ""
    return any(apex_label.endswith(suf) for suf in _WEAK_APEX_SUFFIX)


def preferred_official_host(host: str, name: str) -> str | None:
    """Accept a mountain-site host; rewrite shop subdomains to the apex when the apex fits the name."""
    host = (host or "").lower().removeprefix("www.")
    if not host or is_search_junk_url(f"https://{host}/"):
        return None
    if not weak_official_host(host):
        return host
    parts = host.split(".")
    if len(parts) >= 3:
        # estore.gunstock.com → gunstock.com (US ski sites are almost always *.com/*.net/*.org).
        apex = ".".join(parts[-2:])
        if not weak_official_host(apex) and seed_host_overlaps(name, apex):
            return apex
    return None


def _seed_page_describes(rec: dict[str, Any], name: str) -> bool:
    """Strict check: the page names the resort (or the host does) and talks about skiing."""
    host = host_of(rec.get("final_url") or rec.get("url") or "")
    head = f"{rec.get('title', '')} {(rec.get('text') or '')[:1500]}"
    return bool((mentions_name(head, name) or squash(name) in squash(host)) and SKI_TERMS.search(head))


def seed_host_overlaps(name: str, host: str) -> bool:
    """`stowe.com` for "Stowe Mountain Resort": the host carries the name or one of its distinctive words."""
    sq = squash(host.rsplit(".", 1)[0] if "." in host else host)
    if not sq:
        return False
    if squash(name) and squash(name) in sq:
        return True
    return any(t in sq for t in name_tokens(name))


def _namesake_page(entity: EntityRecord, rec: dict[str, Any]) -> bool:
    head = f"{rec.get('title') or ''} {(rec.get('text') or '')[:600]}"
    if _suffix_hit(entity, head):
        return True
    return any(squash(n) and squash(n) in squash(head) for n in entity.known_unrelated_namesakes)


def _trust_seed_host(
    entity: EntityRecord,
    *,
    name: str,
    host: str,
    seed: str,
    target: str,
    home: dict[str, Any],
    registry: SourceRegistry,
) -> EntityRecord | None:
    """Curated seed whose home page failed the strict check.

    The sheet already says this is the resort's site. When the host itself carries the resort
    name, probe the deep seed and the usual section pages for a page that passes the strict
    check; failing that, accept the host on name overlap alone as long as nothing on it reads
    as a namesake and the site mentions skiing somewhere. Directory and social hosts never
    reach here.
    """
    if not seed_host_overlaps(name, host):
        return None
    if _namesake_page(entity, home):
        entity.resolution_notes.append(f"seed {host} rejected: home page reads as an unrelated namesake")
        return None
    probes: list[str] = []
    if seed.rstrip("/") != target.rstrip("/"):
        probes.append(seed)
    probes.extend(f"https://{host}{path}" for path in SEED_FALLBACK_PATHS)
    verified: dict[str, Any] | None = None
    ski_seen = bool(SKI_TERMS.search(home.get("text") or ""))
    for url in probes:
        if registry.fetches_left() <= 0:
            break
        rec = _fetch_seed_page(registry, url, reason="entity_seed_probe")
        if rec is None or rec.get("fetch_status") != "ok":
            continue
        if _namesake_page(entity, rec):
            entity.resolution_notes.append(f"seed {host} rejected: {url} reads as an unrelated namesake")
            return None
        ski_seen = ski_seen or bool(SKI_TERMS.search(rec.get("text") or ""))
        if _seed_page_describes(rec, name):
            verified = rec
            break
    if verified is None and not ski_seen:
        entity.resolution_notes.append(f"seed {host} rejected: no page on the site mentions skiing")
        return None
    entity.official_domain = host
    entity.official_url = home.get("final_url") or home.get("url") or seed
    entity.official_source_id = (verified or home)["source_id"]
    if verified is not None:
        entity.resolution_notes.append(
            f"official domain {host} seeded_trusted: {verified.get('url')} describes {name} ({verified['source_id']})"
        )
    else:
        entity.resolution_notes.append(
            f"official domain {host} seeded_trusted on host name overlap; home page is a shell ({home['source_id']})"
        )
    assess_source(entity, home)
    for sid in list(registry.sources):
        rec = registry.sources[sid]
        if rec.get("fetch_reason") in {"entity_seed_probe", "entity_seed_reader"} and host_in(
            host_of(rec.get("url") or ""), host
        ):
            assess_source(entity, rec)
    return entity


def _fetch_seed_page(registry: SourceRegistry, url: str, *, reason: str) -> dict[str, Any] | None:
    """Plain fetch first; Jina when the page is blocked, failed, empty, or a JS shell."""
    rec = registry.fetch(url, reason=reason, topic="entity")
    status = (rec or {}).get("fetch_status")
    if rec is not None and status == "ok":
        text = rec.get("text") or ""
        if len(text.strip()) >= 200:
            return rec
        # Thin "ok" shell — try the reader before giving up on this URL.
        status = "js_dependent"
    if status in {"blocked", "failed", "js_dependent", "empty", "non_html"} or rec is None:
        reader = registry.fetch(url, reason=reason, topic="entity", force=True, prefer_reader=True)
        if reader is not None and reader.get("fetch_status") == "ok":
            return reader
    return rec


def _accept_official(
    entity: EntityRecord,
    *,
    host: str,
    url: str,
    source_id: str | None,
    note: str,
) -> EntityRecord:
    entity.official_domain = host
    entity.official_url = url
    entity.official_source_id = source_id
    entity.resolution_notes.append(note)
    return entity


def _recover_unreadable_seed(
    entity: EntityRecord,
    *,
    name: str,
    host: str,
    seed: str,
    target: str,
    home: dict[str, Any],
    registry: SourceRegistry,
) -> EntityRecord | None:
    """Homepage blocked/failed/empty: path probes + Jina, then trust the host on name overlap alone."""
    preferred = preferred_official_host(host, name)
    if preferred is None:
        entity.resolution_notes.append(f"seed {host} rejected: shop/town/condo host is not the mountain site")
        return None
    host = preferred
    # Reader on the homepage / deep seed.
    for url, reason in ((target, "entity_seed_reader"), (seed, "entity_seed_reader")):
        if registry.fetches_left() <= 0:
            break
        rec = registry.fetch(url, reason=reason, topic="entity", force=True, prefer_reader=True)
        if rec is None or rec.get("fetch_status") != "ok":
            continue
        if _namesake_page(entity, rec):
            entity.resolution_notes.append(f"seed {host} rejected: {url} reads as an unrelated namesake")
            return None
        if _seed_page_describes(rec, name):
            _accept_official(
                entity,
                host=host,
                url=rec.get("final_url") or rec.get("url") or seed,
                source_id=rec["source_id"],
                note=f"official domain {host} recovered via reader ({rec['source_id']})",
            )
            assess_source(entity, rec)
            return entity
    # Deep paths that often bypass promo / bot-wall homepages.
    for path in SEED_FALLBACK_PATHS:
        if registry.fetches_left() <= 0:
            break
        url = f"https://{host}{path}"
        rec = _fetch_seed_page(registry, url, reason="entity_seed_probe")
        if rec is None or rec.get("fetch_status") != "ok":
            continue
        if _namesake_page(entity, rec):
            continue
        if _seed_page_describes(rec, name):
            _accept_official(
                entity,
                host=host,
                url=rec.get("final_url") or rec.get("url") or url,
                source_id=rec["source_id"],
                note=f"official domain {host} recovered via {path} ({rec['source_id']})",
            )
            assess_source(entity, rec)
            return entity
    if seed_host_overlaps(name, host):
        status = home.get("fetch_status") or "failed"
        _accept_official(
            entity,
            host=host,
            url=home.get("final_url") or home.get("url") or seed,
            source_id=None,
            note=(
                f"official domain {host} seeded_trusted on host name overlap; "
                f"site {status} automated reads"
            ),
        )
        return entity
    return None


def _try_alias_domain(
    entity: EntityRecord,
    *,
    name: str,
    state: str | None,
    registry: SourceRegistry,
) -> EntityRecord | None:
    alias = lookup_official_alias(name, state)
    if not alias:
        return None
    preferred = preferred_official_host(alias, name)
    if preferred is None:
        return None
    target = f"https://{preferred}/"
    home = _fetch_seed_page(registry, target, reason="entity_alias")
    if home is not None and home.get("fetch_status") == "ok" and _seed_page_describes(home, name):
        _accept_official(
            entity,
            host=preferred,
            url=home.get("final_url") or home.get("url") or target,
            source_id=home["source_id"],
            note=f"official domain {preferred} from curated alias ({home['source_id']})",
        )
        assess_source(entity, home)
        return entity
    if home is not None and home.get("fetch_status") == "ok":
        trusted = _trust_seed_host(
            entity, name=name, host=preferred, seed=target, target=target, home=home, registry=registry
        )
        if trusted is not None:
            return trusted
    if home is not None:
        recovered = _recover_unreadable_seed(
            entity, name=name, host=preferred, seed=target, target=target, home=home, registry=registry
        )
        if recovered is not None:
            return recovered
    if seed_host_overlaps(name, preferred):
        _accept_official(
            entity,
            host=preferred,
            url=target,
            source_id=None,
            note=f"official domain {preferred} from curated alias; site unread",
        )
        return entity
    return None


def resolve_entity(
    name: str,
    state: str | None,
    country: str | None,
    *,
    search: SearchFn,
    registry: SourceRegistry,
    round_index: int = 0,
    seed_official_url: str | None = None,
) -> EntityRecord:
    """Find and verify the official domain before any broad fact extraction."""
    entity = new_entity(name, state, country)
    region = ", ".join(p for p in (state, country) if p)
    if seed_official_url:
        seed = seed_official_url.strip()
        if seed and not seed.startswith("http"):
            seed = f"https://{seed}"
        host = host_of(seed)
        preferred = preferred_official_host(host, name) if host else None
        if host and preferred and preferred != host:
            entity.resolution_notes.append(f"seed {host} rewritten to mountain apex {preferred}")
            host = preferred
            seed = f"https://{host}/"
        thin = bool(host and any(b in host + "/" for b in NO_FETCH_HOSTS))
        if host and preferred is None and not thin:
            entity.resolution_notes.append(
                f"seed {host_of(seed_official_url) or seed} rejected: shop/town/condo host is not the mountain site"
            )
        elif host and not any(d in host for d in DIRECTORY_HOSTS):
            if thin:
                # Facebook / social: keep the full seeded URL; do not claim an official domain.
                home = registry.fetch(seed, reason="entity_seed_thin", topic="entity", allow_blocked=True)
                if home is not None and home.get("fetch_status") == "ok":
                    entity.official_url = home.get("final_url") or home.get("url") or seed
                    entity.official_source_id = home["source_id"]
                    entity.resolution_notes.append(
                        f"thin primary source {host} seeded ({home['source_id']}); no official domain"
                    )
                    assess_source(entity, home)
                    return entity
                entity.resolution_notes.append(
                    f"thin seed {host} could not be read ({(home or {}).get('fetch_status', 'skipped')})"
                )
            else:
                target = seed if urlparse_depth(seed) <= 1 else f"https://{host}/"
                home = registry.fetch(target, reason="entity_seed", topic="entity")
                # Also keep the deep seed (tickets/passes) when the home page verified.
                if home is not None and home.get("fetch_status") == "ok":
                    if _seed_page_describes(home, name):
                        _accept_official(
                            entity,
                            host=host,
                            url=home.get("final_url") or home.get("url") or seed,
                            source_id=home["source_id"],
                            note=f"official domain {host} seeded and verified ({home['source_id']})",
                        )
                        assess_source(entity, home)
                        if seed.rstrip("/") != target.rstrip("/"):
                            registry.fetch(seed, reason="entity_seed_deep", topic="entity")
                        return entity
                    trusted = _trust_seed_host(
                        entity, name=name, host=host, seed=seed, target=target, home=home, registry=registry
                    )
                    if trusted is not None:
                        return trusted
                    entity.resolution_notes.append(f"seed {host} rejected: homepage does not describe {name}")
                elif home is not None and home.get("fetch_status") in {
                    "blocked", "failed", "js_dependent", "empty",
                }:
                    recovered = _recover_unreadable_seed(
                        entity, name=name, host=host, seed=seed, target=target, home=home, registry=registry
                    )
                    if recovered is not None:
                        return recovered
                    entity.resolution_notes.append(
                        f"seed {host} could not be read ({home.get('fetch_status', 'skipped')})"
                    )
                else:
                    entity.resolution_notes.append(
                        f"seed {host or seed} could not be read ({(home or {}).get('fetch_status', 'skipped')})"
                    )
    if not entity.official_domain:
        aliased = _try_alias_domain(entity, name=name, state=state, registry=registry)
        if aliased is not None and entity.official_domain:
            return entity
    queries = [
        f'"{name}" "{state or country or ""}" official resort'.replace(' ""', ""),
        f'"{name}" ski resort {region} official website'.strip(),
        ]
    candidates: dict[str, float] = {}
    for query in queries:
        if registry.queries_left() <= 0:
            break
        rows = registry.record_search(query, search(query, registry.budgets.results_per_query), topic="entity", round_index=round_index)
        for row in rows:
            url, title = row["url"], row["title"]
            host = host_of(url)
            if not host or any(b in host + "/" for b in NO_FETCH_HOSTS) or any(d in host for d in DIRECTORY_HOSTS):
                continue
            preferred = preferred_official_host(host, name)
            if preferred is None:
                entity.resolution_notes.append(f"candidate {host} skipped: shop/town/condo host")
                continue
            host = preferred
            # Record a namesake before discarding the row: the academy/lake/mountain sharing the
            # resort's name is exactly the page that must never become evidence later. Fetching it
            # (rather than only noting the name) leaves an auditable record that it was seen,
            # classified, and refused, so a later run cannot quietly cite it.
            if note_namesake(entity, title, url):
                known = registry.known_url(url)
                rec = registry.get(known) if known else None
                if rec is None:
                    rec = registry.fetch(url, reason="entity_namesake_rejected", topic="entity")
                if rec is not None:
                    assess_source(entity, rec)
                continue
            if "wikipedia.org" in host or any(host_in(host, d) for d in PASS_PROVIDERS.values()):
                continue
            blob = f"{title} {row['snippet']}"
            score = 0.0
            if squash(name) and squash(name) in squash(host):
                score += 5
            elif any(t in squash(host) for t in name_tokens(name)):
                score += 3
            if mentions_name(title, name):
                score += 3
            elif mentions_name(blob, name):
                score += 1
            if SKI_TERMS.search(blob):
                score += 2
            if _state_mentioned(entity, blob):
                score += 1
            if urlparse_depth(url) <= 1:
                score += 1
            if re.search(r"\b(?:review|reviews|deals?|best)\b", title, re.IGNORECASE):
                score -= 2
            if score >= 5:
                candidates[host] = max(candidates.get(host, 0), score)
    if not entity.official_domain:
        for host, _score in sorted(candidates.items(), key=lambda kv: -kv[1])[:3]:
            home = _fetch_seed_page(registry, f"https://{host}/", reason="entity_probe")
            if home is None or home["fetch_status"] not in ("ok",):
                entity.resolution_notes.append(
                    f"candidate {host} could not be read ({(home or {}).get('fetch_status', 'skipped')})"
                )
                # Still try path probes / reader recovery for name-overlapping hosts.
                if home is not None and seed_host_overlaps(name, host):
                    recovered = _recover_unreadable_seed(
                        entity,
                        name=name,
                        host=host,
                        seed=f"https://{host}/",
                        target=f"https://{host}/",
                        home=home,
                        registry=registry,
                    )
                    if recovered is not None:
                        break
                continue
            head = f"{home.get('title', '')} {home['text'][:1500]}"
            if (mentions_name(head, name) or squash(name) in squash(host)) and SKI_TERMS.search(head):
                _accept_official(
                    entity,
                    host=host,
                    url=home["url"],
                    source_id=home["source_id"],
                    note=f"official domain {host} verified from homepage {home['source_id']}",
                )
                assess_source(entity, home)
                break
            entity.resolution_notes.append(f"candidate {host} rejected: homepage does not describe {name}")
    if not entity.official_domain:
        entity.resolution_notes.append("official domain not established; operating facts must come from other verified sources")
    return entity


def urlparse_depth(url: str) -> int:
    from urllib.parse import urlsplit

    return len([p for p in urlsplit(url).path.split("/") if p])
