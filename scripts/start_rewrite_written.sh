#!/usr/bin/env bash
# Write+humanize already-harvested jsonl beside the overnight search+write walker.
set -u
BASE=/home/lola/ski
LOCK="$BASE/rewrite_written.lock"
LOG="$BASE/output/ollama_resort_copy/rewrite_written.log"
exec 8>"$LOCK"
flock -n 8 || { echo "$(date -Is) rewrite: lock held"; exit 0; }
set -a
# shellcheck disable=SC1090
. /home/lola/.config/ski/openrouter.env
set +a
export LLM_PROVIDER=openrouter
unset OPENROUTER_RPM || true
export PYTHONUNBUFFERED=1
export PYTHONPATH=/home/lola/ski/repo/scripts
export AWS_DEFAULT_REGION=us-east-1
export AWS_REGION=us-east-1
export RESORT_FACTS_PUSH=1
mkdir -p "$BASE/output/ollama_resort_copy/rewritten_v2"
echo "=== rewrite written start $(date -u) ===" | tee -a "$LOG"
/usr/bin/python3 /home/lola/ski/repo/scripts/rewrite_written_essays.py 2>&1 | tee -a "$LOG"
echo "=== rewrite written exit:$? $(date -u) ===" | tee -a "$LOG"
