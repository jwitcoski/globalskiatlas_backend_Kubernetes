#!/usr/bin/env python3
"""Upload a finished region package to S3, then delete the local folder.

Watches DATA_ROOT/export-ready/<stamp>/manifest.json. Each region is synced
to s3://$S3_BUCKET/<region>/ with the same file types the pipeline uploads.
The package directory is removed only after every region sync succeeds.
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
from pathlib import Path


def data_root() -> Path:
    return Path(os.environ.get("DATA_ROOT") or "/data")


def bucket() -> str:
    return os.environ.get("S3_BUCKET") or os.environ.get("EXPORT_S3_BUCKET") or "globalskiatlas-backend-k8s-output"


def ready_packages() -> list[Path]:
    root = data_root() / "export-ready"
    if not root.is_dir():
        return []
    found = []
    for child in sorted(root.iterdir()):
        if child.is_dir() and (child / "manifest.json").is_file() and not (child / "uploaded").is_file():
            found.append(child)
    return found


def sync_region(package: Path, region: str) -> None:
    src = package / region
    if not src.is_dir():
        print(f"export-s3: missing {region}, skipping", flush=True)
        return
    dest = f"s3://{bucket()}/{region}/"
    print(f"export-s3: sync {src} -> {dest}", flush=True)
    cmd = [
        "aws", "s3", "sync", str(src), dest,
        "--exclude", "*",
        "--include", "*.parquet",
        "--include", "*.geojson",
        "--include", "*.csv",
        "--include", "dems/*.tif",
        "--include", "dems/**/*.tif",
        "--no-progress",
    ]
    subprocess.check_call(cmd)


def export_package(package: Path) -> None:
    manifest = json.loads((package / "manifest.json").read_text(encoding="utf-8"))
    regions = list(manifest.get("regions") or [])
    print(f"export-s3: {package.name} {len(regions)} regions", flush=True)
    for region in regions:
        sync_region(package, region)
    (package / "uploaded").write_text(time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()) + "\n", encoding="utf-8")
    shutil.rmtree(package)
    print(f"export-s3: removed {package}", flush=True)


def main() -> int:
    pause = int(os.environ.get("EXPORT_SLEEP", "30"))
    print(f"export-s3: watching {data_root() / 'export-ready'} bucket {bucket()}", flush=True)
    while True:
        packages = ready_packages()
        if not packages:
            time.sleep(pause)
            continue
        for package in packages:
            try:
                export_package(package)
            except subprocess.CalledProcessError as exc:
                print(f"export-s3: sync failed for {package.name}: {exc}", flush=True)
                time.sleep(pause)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
