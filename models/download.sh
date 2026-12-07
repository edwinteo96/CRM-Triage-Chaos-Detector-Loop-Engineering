#!/usr/bin/env bash
# Downloads the GGUF model files (too large for git) into this directory.
set -euo pipefail
cd "$(dirname "$0")"

fetch() {
  local out=$1 url=$2
  if [ -f "$out" ]; then echo "[skip] $out exists"; return; fi
  echo "[download] $out"
  curl -fL --retry 3 -C - -o "$out.part" "$url"
  mv "$out.part" "$out"
}

fetch lfm3-1.7b.gguf "https://huggingface.co/LiquidAI/LFM3-1.7B-GGUF/resolve/main/LFM3-1.7B-Q4_K_M.gguf"
fetch nomic-embed.gguf "https://huggingface.co/nomic-ai/nomic-embed-text-v1.5-GGUF/resolve/main/nomic-embed-text-v1.5.Q8_0.gguf"
