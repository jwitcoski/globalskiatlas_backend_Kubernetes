#!/usr/bin/env python3
"""Each box: claim a region, cut it from the shared planet onto local scratch,
run the 11-step pipeline into DATA_ROOT on 9010, then delete the cut.
"""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "scripts"))
import cut_region_pbfs  # noqa: E402
import update_phases  # noqa: E402
import worker_status  # noqa: E402
from list_regions_for_pipeline import load_region_rows  # noqa: E402


def data_root() -> Path:
    return Path(os.environ.get("DATA_ROOT") or "/data")


def planet_pbf() -> Path:
    return Path(os.environ.get("PLANET_PBF") or "/osm/planet.osm.pbf")


def scratch_dir() -> Path:
    return Path(os.environ.get("SCRATCH") or "/scratch")


def wait_planet() -> None:
    ready = Path(os.environ.get("PLANET_READY") or "/osm/planet.ready")
    planet = planet_pbf()
    while not planet.is_file() or planet.stat().st_size < 1000:
        print(f"region-worker: waiting for planet {planet}", flush=True)
        time.sleep(30)
    while ready.is_file() is False and os.environ.get("WAIT_PLANET_READY", "1") == "1":
        print(f"region-worker: waiting for {ready}", flush=True)
        time.sleep(30)


def ordered_rows() -> list[tuple[str, str, object]]:
    rows = load_region_rows()
    by_path = {r[0]: r for r in rows}
    phases = update_phases.load_phases()
    if not phases:
        return rows
    seen: set[str] = set()
    out: list[tuple[str, str, object]] = []
    paths = list(by_path)
    for phase in phases:
        for path in update_phases.paths_for_phase(phase, paths):
            if path not in seen:
                seen.add(path)
                out.append(by_path[path])
    for path, row in by_path.items():
        if path not in seen:
            out.append(row)
    return out


def claim_dir(region: str) -> Path:
    return data_root() / "resort-jobs" / "region-claimed" / region.replace("/", "-")


def skip_dir(region: str) -> Path:
    return data_root() / "resort-jobs" / "region-skipped" / region.replace("/", "-")


def already_done(region: str) -> bool:
    return (data_root() / region / "ski_areas.parquet").is_file()


def claim(region: str) -> bool:
    lock = claim_dir(region)
    lock.parent.mkdir(parents=True, exist_ok=True)
    host = os.environ.get("HOSTNAME") or ""
    if lock.is_dir():
        marker = lock / "host"
        try:
            return marker.read_text(encoding="utf-8").strip() == host
        except OSError:
            return False
    try:
        lock.mkdir()
        (lock / "host").write_text(host, encoding="utf-8")
        return True
    except FileExistsError:
        return False


def mark_skip(region: str, reason: str) -> None:
    path = skip_dir(region)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.mkdir(exist_ok=True)
    (path / "reason").write_text(reason + "\n", encoding="utf-8")


def next_region() -> tuple[str, str, object] | None:
    for region, url, dist in ordered_rows():
        if already_done(region):
            continue
        if skip_dir(region).is_dir():
            continue
        if claim(region):
            return region, url, dist
    return None


def cut_local(region: str, pbf_url: str) -> Path | None:
    dest = scratch_dir() / "cut.osm.pbf"
    work = scratch_dir() / "cut-work"
    if dest.exists():
        dest.unlink()
    work.mkdir(parents=True, exist_ok=True)
    ok = cut_region_pbfs.extract_one(planet_pbf(), region, pbf_url, dest, work)
    if not ok:
        return None
    return dest


def run_pipeline(region: str, pbf: Path, dist: object) -> int:
    out = data_root() / region
    out.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    env["LOCAL_PBF"] = str(pbf)
    env["REGION"] = region
    env["DATA"] = str(out)
    env["S3_BUCKET"] = ""
    if dist:
        env["OSM_NEARBY_CLUSTER_DIST_M"] = str(dist)
    print(f"region-worker: pipeline {region} {pbf} -> {out}", flush=True)
    return subprocess.call(["sh", str(REPO / "scripts" / "run_iceland_pipeline_aws.sh")], env=env, cwd=str(REPO))


def discard_cut() -> None:
    dest = scratch_dir() / "cut.osm.pbf"
    if dest.exists():
        dest.unlink()
        print(f"region-worker: discarded {dest}", flush=True)
    work = scratch_dir() / "cut-work"
    if work.is_dir():
        shutil.rmtree(work, ignore_errors=True)


def main() -> int:
    wait_planet()
    scratch_dir().mkdir(parents=True, exist_ok=True)
    worker_status.set_activity(state="idle", item="waiting for a region")
    worker_status.start_heartbeat()
    while True:
        job = next_region()
        if not job:
            worker_status.set_activity(state="idle", item="idle")
            print("region-worker: idle", flush=True)
            time.sleep(int(os.environ.get("WORKER_SLEEP", "30")))
            continue
        region, url, dist = job
        print(f"region-worker: claimed {region}", flush=True)
        worker_status.set_activity(state="running", region=region, phase="cut", item=f"cutting {region}")
        try:
            pbf = cut_local(region, url)
            if pbf is None:
                worker_status.set_activity(state="idle", region=region, phase="skip", item=f"skipped {region}")
                mark_skip(region, "no geofabrik poly or extract failed")
                continue
            worker_status.set_activity(state="running", region=region, phase="pipeline", item=f"pipeline {region}")
            code = run_pipeline(region, pbf, dist)
            print(f"region-worker: {region} exit {code}", flush=True)
            worker_status.set_activity(
                state="idle" if os.environ.get("ONCE") == "1" else "running",
                region=region,
                phase="done" if code == 0 else "error",
                item=f"{region} exit {code}",
            )
        finally:
            discard_cut()
        if os.environ.get("ONCE") == "1":
            return 0
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
