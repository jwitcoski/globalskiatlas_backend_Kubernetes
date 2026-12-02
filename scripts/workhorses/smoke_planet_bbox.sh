#!/bin/bash
set -euo pipefail
# Tiny Colorado bbox extract from the full planet (osmium on 9010).
osmium extract -O --strategy complete_ways -b -106.9,39.1,-106.7,39.3 /osm/planet.osm.pbf -o /osm/test/aspen-bbox.osm.pbf
osmium fileinfo /osm/test/aspen-bbox.osm.pbf
echo PLANET_EXTRACT_OK
