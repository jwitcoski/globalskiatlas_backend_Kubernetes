#!/usr/bin/env python3
"""Read OSM from a local planet PBF via osmium. No Overpass or MapLark."""
from __future__ import annotations

import json
import os
import subprocess
import time
from pathlib import Path


def planet_pbf() -> Path:
    raw = (os.environ.get("PLANET_PBF") or os.environ.get("OSM_PBF") or "").strip()
    if not raw:
        raise SystemExit("PLANET_PBF is not set")
    return Path(raw)


def planet_ready_path(pbf: Path | None = None) -> Path:
    pbf = pbf or planet_pbf()
    override = (os.environ.get("PLANET_READY") or "").strip()
    if override:
        return Path(override)
    return pbf.with_name("planet.ready")


def regions_dir() -> Path:
    raw = (os.environ.get("OSM_REGIONS_DIR") or "").strip()
    if raw:
        return Path(raw)
    return planet_pbf().parent / "regions"


def region_pbf(region: str | None = None) -> Path | None:
    region = (region or os.environ.get("REGION") or "").strip().strip("/")
    if not region:
        return None
    path = regions_dir() / f"{region}.osm.pbf"
    if path.is_file() and path.stat().st_size > 1000:
        return path
    return None


def source_pbf(region: str | None = None) -> Path:
    """Prefer a cut region file; fall back to the full planet."""
    cut = region_pbf(region)
    if cut is not None:
        print(f"planet: using region {cut}", flush=True)
        return cut
    return wait_planet_ready()


def wait_planet_ready(timeout_s: float | None = None) -> Path:
    pbf = planet_pbf()
    ready = planet_ready_path(pbf)
    deadline = None if timeout_s is None else time.time() + timeout_s
    while True:
        if pbf.is_file() and ready.is_file():
            return pbf
        if deadline is not None and time.time() >= deadline:
            raise SystemExit(f"planet not ready: {pbf} / {ready}")
        print(f"planet: waiting for {ready}", flush=True)
        time.sleep(20)


def _run(cmd: list[str], cwd: Path | None = None) -> None:
    print("+", " ".join(cmd), flush=True)
    subprocess.run(cmd, check=True, cwd=cwd)


def _osmium_export(pbf: Path, geojson: Path) -> None:
    _run([
        "osmium", "export", "-f", "geojson", "--overwrite",
        "--add-unique-id=type_id", "-o", str(geojson), str(pbf),
    ])


def _geom_to_overpass(geom: dict | None) -> tuple[list[dict], dict | None]:
    if not geom:
        return [], None
    gtype = geom.get("type")
    coords = geom.get("coordinates")
    if gtype == "Point" and coords:
        lon, lat = float(coords[0]), float(coords[1])
        return [{"lon": lon, "lat": lat}], {"minlon": lon, "minlat": lat, "maxlon": lon, "maxlat": lat}
    ring = coords
    if gtype == "Polygon" and coords:
        ring = coords[0]
    elif gtype == "MultiPolygon" and coords:
        ring = coords[0][0]
    elif gtype == "LineString":
        ring = coords
    elif gtype == "MultiLineString" and coords:
        ring = coords[0]
    else:
        ring = []
    geometry = [{"lon": float(p[0]), "lat": float(p[1])} for p in ring if len(p) >= 2]
    if not geometry:
        return [], None
    lons = [p["lon"] for p in geometry]
    lats = [p["lat"] for p in geometry]
    bounds = {"minlon": min(lons), "minlat": min(lats), "maxlon": max(lons), "maxlat": max(lats)}
    return geometry, bounds


def feature_to_element(feat: dict) -> dict | None:
    props = dict(feat.get("properties") or {})
    fid = str(feat.get("id") or props.get("@id") or "")
    osm_type = props.pop("@type", None)
    osm_id = props.pop("@id", None)
    if "/" in fid:
        osm_type, osm_id = fid.split("/", 1)
    else:
        prefix = {"n": "node", "w": "way", "r": "relation", "a": "way"}
        if fid and fid[0] in prefix and fid[1:].isdigit():
            osm_type = prefix[fid[0]]
            osm_id = fid[1:]
    if osm_type is None and props.get("osm_type"):
        osm_type = props.get("osm_type")
    if osm_id is None:
        osm_id = props.get("osm_id") or props.get("osm_way_id") or props.get("osm_relation_id")
    if osm_id is None:
        return None
    try:
        oid = int(str(osm_id).split("/")[-1])
    except ValueError:
        return None
    tags = {
        k: str(v)
        for k, v in props.items()
        if v is not None and not str(k).startswith("@") and k not in ("osm_id", "osm_way_id", "osm_relation_id", "osm_type")
    }
    geometry, bounds = _geom_to_overpass(feat.get("geometry"))
    el: dict = {"type": osm_type or "way", "id": oid, "tags": tags}
    if geometry:
        el["geometry"] = geometry
        if len(geometry) == 1:
            el["lon"] = geometry[0]["lon"]
            el["lat"] = geometry[0]["lat"]
    if bounds:
        el["bounds"] = bounds
    return el


def geojson_elements(path: Path) -> list[dict]:
    data = json.loads(path.read_text(encoding="utf-8"))
    out = []
    for feat in data.get("features") or []:
        el = feature_to_element(feat)
        if el:
            out.append(el)
    return out


def extract_ids(planet: Path, work: Path, osm_id: str) -> Path:
    out = work / f"id-{osm_id}.osm.pbf"
    if out.is_file() and out.stat().st_size >= 100:
        print(f"planet: reuse {out}", flush=True)
        return out
    cmd = [
        "osmium", "getid", "--overwrite", "--add-referenced",
        str(planet), f"w{osm_id}", f"r{osm_id}", "-o", str(out),
    ]
    print("+", " ".join(cmd), flush=True)
    # Exit 1 means at least one id was missing (way vs relation). The other may still be in out.
    completed = subprocess.run(cmd, check=False)
    if completed.returncode not in (0, 1) or not out.is_file() or out.stat().st_size < 100:
        raise SystemExit(f"osmium getid failed rc={completed.returncode} size={out.stat().st_size if out.is_file() else 0}")
    return out


def extract_bbox(planet: Path, work: Path, bbox: tuple[float, float, float, float], name: str) -> Path:
    minlon, minlat, maxlon, maxlat = bbox
    out = work / f"{name}.osm.pbf"
    box = f"{minlon},{minlat},{maxlon},{maxlat}"
    _run([
        "osmium", "extract", "--overwrite", "--strategy", "complete_ways",
        "-b", box, str(planet), "-o", str(out),
    ])
    return out


def fetch_element(wid: str, work: Path) -> dict | None:
    planet = source_pbf()
    pbf = extract_ids(planet, work, str(wid))
    geo = work / f"id-{wid}.geojson"
    _osmium_export(pbf, geo)
    hits = []
    for el in geojson_elements(geo):
        tags = el.get("tags") or {}
        if tags.get("landuse") == "winter_sports" or tags.get("leisure") == "ski_resort":
            hits.append(el)
    hits.sort(key=lambda el: len(el.get("geometry") or []), reverse=True)
    if hits:
        return hits[0]
    els = geojson_elements(geo)
    return els[0] if els else None


def fetch_bbox_elements(bbox: tuple[float, float, float, float], work: Path, name: str) -> list[dict]:
    planet = source_pbf()
    pbf = extract_bbox(planet, work, bbox, name)
    geo = work / f"{name}.geojson"
    _osmium_export(pbf, geo)
    return geojson_elements(geo)


def winter_sports_pbf(planet: Path | None = None) -> Path:
    planet = planet or planet_pbf()
    override = (os.environ.get("WINTER_SPORTS_PBF") or "").strip()
    if override:
        return Path(override)
    return planet.with_name("winter_sports.osm.pbf")


def named_winter_sports_ids(work: Path) -> list[str]:
    planet = wait_planet_ready()
    cached = winter_sports_pbf(planet)
    src = cached if cached.is_file() else planet
    filtered = work / "named-winter-sports.osm.pbf"
    _run([
        "osmium", "tags-filter", "-O", str(src),
        "wr/landuse=winter_sports", "-o", str(filtered),
    ])
    geo = work / "named-winter-sports.geojson"
    _osmium_export(filtered, geo)
    ids = []
    seen: set[str] = set()
    for el in geojson_elements(geo):
        tags = el.get("tags") or {}
        if tags.get("landuse") != "winter_sports":
            continue
        if not (tags.get("name") or "").strip():
            continue
        if el.get("type") not in ("way", "relation"):
            continue
        wid = str(el.get("id"))
        if wid not in seen:
            seen.add(wid)
            ids.append(wid)
    return ids


def search_named(name: str, bbox: tuple[float, float, float, float] | None, work: Path) -> list[dict]:
    needle = (name or "").strip().lower()
    if not needle:
        return []
    if bbox:
        els = fetch_bbox_elements(bbox, work, "name-search")
    else:
        planet = wait_planet_ready()
        src = winter_sports_pbf(planet)
        pbf = src if src.is_file() else planet
        geo = work / "ws-search.geojson"
        filtered = work / "ws-search.osm.pbf"
        _run(["osmium", "tags-filter", "-O", str(pbf), "wr/landuse=winter_sports", "-o", str(filtered)])
        _osmium_export(filtered, geo)
        els = geojson_elements(geo)
    hit = []
    for el in els:
        tags = el.get("tags") or {}
        if tags.get("landuse") != "winter_sports":
            continue
        if needle not in (tags.get("name") or "").lower():
            continue
        if el.get("type") in ("way", "relation"):
            hit.append(el)
    return hit
