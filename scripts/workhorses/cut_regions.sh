#!/bin/sh
# Cut region PBFs from the planet on 9010. Extra args go to cut_region_pbfs.py
# e.g. --only north-america/us/pennsylvania   --continent north-america
set -eu
OSM_DIR="${OSM_DIR:-/mnt/ski-data/osm}"
CODE="${CODE:-/home/lola/homeserver/ski/code}"
exec docker run --rm --name osm-region-cut \
  -e PLANET_PBF=/osm/planet.osm.pbf \
  -e OSM_REGIONS_DIR=/osm/regions \
  -v "$OSM_DIR":/osm \
  -v "$CODE/cut_region_pbfs.py":/app/scripts/cut_region_pbfs.py:ro \
  globalskiatlas-pipeline:resume \
  python -u /app/scripts/cut_region_pbfs.py --planet /osm/planet.osm.pbf --out /osm/regions --skip-existing "$@"
