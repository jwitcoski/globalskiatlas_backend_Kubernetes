#!/usr/bin/env bash
# Write+publish every non-NA ski region in region_queue.tsv.
set -u
BASE=/home/lola/ski
QUEUE="$BASE/world_region_queue.tsv"
LOG="$BASE/output/ollama_resort_copy/world_overnight.log"
LOCK="$BASE/run_regions.lock"
mkdir -p "$BASE/output/ollama_resort_copy"
exec 9>"$LOCK"
flock -n 9 || { echo "$(date -Is) world overnight: lock held"; exit 0; }

python3 - <<'PY'
from pathlib import Path
src = Path("/home/lola/ski/region_queue.tsv")
dst = Path("/home/lola/ski/world_region_queue.tsv")
na = {"United States of America", "Canada", "Mexico", "Greenland"}
rows = []
for line in src.read_text(encoding="utf-8").splitlines():
    if not line.strip():
        continue
    country = line.split("\t")[0]
    if country not in na:
        rows.append(line)
dst.write_text("\n".join(rows) + "\n", encoding="utf-8")
print(f"world queue {len(rows)} regions")
PY

echo "=== world overnight start $(date -u) ===" | tee -a "$LOG"
while IFS=$'\t' read -r country state count; do
  [ -n "$country" ] || continue
  echo "$(date -Is) region $country / $state ($count)" | tee -a "$LOG"
  if [ -n "$state" ]; then
    "$BASE/run_region.sh" "$country" "$state" || echo "$(date -Is) region failed $country $state" | tee -a "$LOG"
  else
    "$BASE/run_region.sh" "$country" || echo "$(date -Is) region failed $country" | tee -a "$LOG"
  fi
done < "$QUEUE"
echo "=== world overnight done $(date -u) ===" | tee -a "$LOG"
