#!/usr/bin/env python3
"""Each box: claim a region, cut it from the shared planet onto local scratch,
run the 11-step pipeline into DATA_ROOT on 9010, then delete the cut.
"""
from __future__ import annotations

import json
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


def finished_flag() -> Path:
    return data_root() / "resort-jobs" / "pipeline-finished"


def queue_settled() -> bool:
    """Every region has a finished parquet or a skip marker. Nothing left to claim."""
    for region, _url, _dist in ordered_rows():
        if already_done(region):
            continue
        if skip_dir(region).is_dir():
            continue
        return False
    return True


def _is_packager() -> bool:
    host = (os.environ.get("HOSTNAME") or "").lower()
    return "9010" in host


def package_outputs() -> Path:
    """Move finished region trees into one folder. One packager, then the others stop."""
    flag = finished_flag()
    if flag.is_file():
        return data_root() / flag.read_text(encoding="utf-8").strip()
    lock = data_root() / "resort-jobs" / "export-lock"
    lock.parent.mkdir(parents=True, exist_ok=True)
    try:
        lock.mkdir()
    except FileExistsError:
        for _ in range(60):
            if flag.is_file():
                return data_root() / flag.read_text(encoding="utf-8").strip()
            time.sleep(2)
        raise SystemExit("region-worker: export lock held, package did not finish")
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    dest = data_root() / "export-ready" / stamp
    dest.mkdir(parents=True, exist_ok=True)
    moved: list[str] = []
    try:
        for region, _url, _dist in ordered_rows():
            src = data_root() / region
            if not src.exists():
                continue
            target = dest / region
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(str(src), str(target))
            moved.append(region)
            print(f"region-worker: packaged {region}", flush=True)
        manifest = {
            "created": stamp,
            "regions": moved,
            "bucket": os.environ.get("EXPORT_S3_BUCKET") or "globalskiatlas-backend-k8s-output",
        }
        (dest / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        flag.write_text(f"export-ready/{stamp}\n", encoding="utf-8")
        print(f"region-worker: package ready {dest} ({len(moved)} regions)", flush=True)
    finally:
        shutil.rmtree(lock, ignore_errors=True)
    return dest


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


def share_output(path: Path) -> None:
    """Other boxes see this disk through sshfs and are not the local root user."""
    path.mkdir(parents=True, exist_ok=True)
    cur = path
    root = data_root()
    while True:
        try:
            cur.chmod(0o777)
        except OSError:
            pass
        if cur == root or cur.parent == cur:
            break
        cur = cur.parent


def run_pipeline(region: str, pbf: Path, dist: object) -> int:
    out = data_root() / region
    share_output(out)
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
        if finished_flag().is_file():
            print("region-worker: pipeline finished, stopping", flush=True)
            worker_status.set_activity(state="idle", item="stopped")
            return 0
        job = next_region()
        if not job:
            if queue_settled():
                if _is_packager():
                    worker_status.set_activity(state="running", phase="package", item="packaging regions")
                    package_outputs()
                else:
                    print("region-worker: queue finished, waiting for the package", flush=True)
                    time.sleep(int(os.environ.get("WORKER_SLEEP", "30")))
                continue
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
