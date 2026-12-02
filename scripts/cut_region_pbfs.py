#!/usr/bin/env python3
"""Cut per-region PBFs from planet.osm.pbf using Geofabrik .poly outlines.

osmium can write several extracts in one read of the source. Batch size is
capped so 9010's 15 GB RAM is enough.

Env: PLANET_PBF, OSM_REGIONS_DIR (default $PLANET_DIR/regions)
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "scripts"))
from list_regions_for_pipeline import load_region_rows  # noqa: E402


def regions_dir() -> Path:
    raw = (os.environ.get("OSM_REGIONS_DIR") or "").strip()
    if raw:
        return Path(raw)
    planet = Path(os.environ.get("PLANET_PBF") or "/mnt/ski-data/osm/planet.osm.pbf")
    return planet.parent / "regions"


def region_pbf_path(region: str, root: Path | None = None) -> Path:
    return (root or regions_dir()) / f"{region}.osm.pbf"


def poly_url(pbf_url: str) -> str | None:
    if "download.geofabrik.de" not in (pbf_url or ""):
        return None
    if not pbf_url.endswith("-latest.osm.pbf"):
        return None
    return pbf_url[: -len("-latest.osm.pbf")] + ".poly"


def fetch_poly(url: str, dest: Path) -> Path | None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.is_file() and dest.stat().st_size > 20:
        return dest
    req = urllib.request.Request(url, headers={"User-Agent": "globalskiatlas-region-cut/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            dest.write_bytes(resp.read())
    except urllib.error.HTTPError as exc:
        print(f"cut: poly {url} -> HTTP {exc.code}, skip", flush=True)
        return None
    except Exception as exc:
        print(f"cut: poly {url} -> {exc}, skip", flush=True)
        return None
    return dest


def write_extract_config(jobs: list[dict], config_path: Path) -> None:
    extracts = []
    for job in jobs:
        extracts.append({
            "output": str(job["output"]),
            "output_format": "pbf",
            "description": job["region"],
            "polygon": {
                "file_name": str(job["poly"]),
                "file_type": "poly",
            },
        })
    config_path.write_text(json.dumps({"extracts": extracts}, indent=2), encoding="utf-8")


def extract_one(planet: Path, region: str, pbf_url: str, dest: Path, work: Path) -> bool:
    """Cut one region from planet into dest. Returns False if there is no poly."""
    url = poly_url(pbf_url)
    if not url:
        print(f"cut: skip {region} (no geofabrik poly)", flush=True)
        return False
    poly = fetch_poly(url, work / "polys" / (region.replace("/", "-") + ".poly"))
    if poly is None:
        return False
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".osm.pbf.partial")
    job = {"region": region, "poly": poly, "output": tmp}
    run_batch(planet, [job], work)
    if not tmp.is_file() or tmp.stat().st_size < 1000:
        print(f"cut: FAILED {region}", flush=True)
        return False
    tmp.replace(dest)
    print(f"cut: wrote {dest} ({dest.stat().st_size} bytes)", flush=True)
    return True


def run_batch(source: Path, jobs: list[dict], work: Path) -> None:
    if not jobs:
        return
    cfg = work / "extracts.json"
    write_extract_config(jobs, cfg)
    for job in jobs:
        job["output"].parent.mkdir(parents=True, exist_ok=True)
    print(f"cut: {len(jobs)} extracts from {source} -> {[j['region'] for j in jobs]}", flush=True)
    cmd = [
        "osmium", "extract", "--strategy", "complete_ways", "--overwrite",
        "-c", str(cfg), str(source),
    ]
    print("+", " ".join(cmd), flush=True)
    subprocess.run(cmd, check=True)


def select_rows(only: str | None, continent: str | None) -> list[tuple[str, str]]:
    rows = [(r, u) for r, u, _ in load_region_rows()]
    if only:
        rows = [(r, u) for r, u in rows if r == only]
    if continent:
        c = continent.strip().lower().replace("_", "-")
        rows = [(r, u) for r, u in rows if r == c or r.startswith(c + "/")]
    return rows


def main() -> int:
    ap = argparse.ArgumentParser(description="Cut region PBFs from the local planet")
    ap.add_argument("--planet", default=os.environ.get("PLANET_PBF") or "/mnt/ski-data/osm/planet.osm.pbf")
    ap.add_argument("--out", default="")
    ap.add_argument("--only", default="", help="One region path, e.g. north-america/us/pennsylvania")
    ap.add_argument("--continent", default="")
    ap.add_argument("--batch-size", type=int, default=8)
    ap.add_argument("--skip-existing", action="store_true")
    args = ap.parse_args()
    planet = Path(args.planet)
    if not planet.is_file():
        print(f"planet missing: {planet}", file=sys.stderr)
        return 1
    out_root = Path(args.out) if args.out else regions_dir()
    out_root.mkdir(parents=True, exist_ok=True)
    work = out_root / "_work"
    work.mkdir(parents=True, exist_ok=True)
    os.environ["PLANET_PBF"] = str(planet)

    jobs = []
    for region, pbf_url in select_rows(args.only or None, args.continent or None):
        url = poly_url(pbf_url)
        if not url:
            print(f"cut: skip {region} (no geofabrik poly)", flush=True)
            continue
        dest = region_pbf_path(region, out_root)
        if args.skip_existing and dest.is_file() and dest.stat().st_size > 1000:
            print(f"cut: exists {region}", flush=True)
            continue
        poly = fetch_poly(url, work / "polys" / (region.replace("/", "-") + ".poly"))
        if poly is None:
            continue
        tmp = dest.with_suffix(".osm.pbf.partial")
        jobs.append({"region": region, "poly": poly, "output": tmp, "final": dest})

    print(f"cut: {len(jobs)} regions queued, batch {args.batch_size}", flush=True)
    batch_n = max(1, args.batch_size)
    for i in range(0, len(jobs), batch_n):
        chunk = jobs[i : i + batch_n]
        run_batch(planet, chunk, work)
        for job in chunk:
            tmp: Path = job["output"]
            final: Path = job["final"]
            if not tmp.is_file() or tmp.stat().st_size < 1000:
                print(f"cut: FAILED {job['region']} size={tmp.stat().st_size if tmp.is_file() else 0}", flush=True)
                continue
            final.parent.mkdir(parents=True, exist_ok=True)
            tmp.replace(final)
            print(f"cut: wrote {final} ({final.stat().st_size} bytes)", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
