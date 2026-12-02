#!/bin/sh
set -eu
LOG=/mnt/ski-data/osm/montage-full.log
: > "$LOG"
exec docker run --rm --name montage-full \
  -e ACTION=update \
  -e WINTER_SPORTS_ID=45096232 \
  -e REGION=north-america/us/pennsylvania \
  -e NAME="Montage Mountain Ski Area" \
  -e JOB_ID=montage-full-test \
  -e DATA_ROOT=/data \
  -e PLANET_PBF=/osm/planet.osm.pbf \
  -e PLANET_READY=/osm/planet.ready \
  -e OSM_REGIONS_DIR=/osm/regions \
  -e WORK_DIR=/tmp/one_resort/montage-full \
  -e PYTHONPATH=/app/scripts \
  -e PYTHONUNBUFFERED=1 \
  -e SKIP_S3=1 \
  -e SKIP_PMTILES=1 \
  -e SKIP_INVALIDATE=1 \
  -e SKIP_REGION_DDB=1 \
  -e SKIP_ESSAY=1 \
  -e SKIP_WIKI=1 \
  -e SKIP_GAME_PLAY_S3=1 \
  -e BOUNDARIES=/app/boundaries \
  -v /mnt/ski-data/osm:/osm:ro \
  -v /home/lola/globalskiatlas/output:/data \
  -v /mnt/ski-data/scratch:/tmp/one_resort \
  -v /mnt/ski-data/scratch/cache:/app/cache \
  -v /home/lola/homeserver/ski/code/run_one_resort.py:/app/scripts/run_one_resort.py:ro \
  -v /home/lola/homeserver/ski/code/planet_osm.py:/app/scripts/planet_osm.py:ro \
  -v /home/lola/homeserver/ski/code/update_phases.py:/app/scripts/update_phases.py:ro \
  -v /home/lola/homeserver/ski/code/update_phases.yaml:/app/config/update_phases.yaml:ro \
  -v /home/lola/homeserver/ski/code/game_export:/app/game_export \
  globalskiatlas-pipeline:resume \
  python -u /app/scripts/run_one_resort.py
