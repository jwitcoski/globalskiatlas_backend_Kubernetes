#!/bin/sh
# Stop leftover LocalAI / Ollama processes on a former AI box.
crontab -l > /tmp/crontab.bak.ai || true
crontab -l 2>/dev/null | grep -v ollama | grep -v start_regions | grep -v copy_status | grep -v publish_ai_copy | crontab - || true
pkill -f /home/lola/ollama || true
systemctl --user stop searxng.service || true
systemctl --user disable searxng.service || true
echo LocalAI/Ollama stop attempted on "$(hostname)"
crontab -l || true
pgrep -af ollama || echo no-ollama
