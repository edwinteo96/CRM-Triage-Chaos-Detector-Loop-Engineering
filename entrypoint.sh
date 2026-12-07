#!/usr/bin/env bash
set -e

echo "[init] Clearing SQLite database for fresh demo run..."
rm -f /data/chaos.db /data/chaos.db-wal /data/chaos.db-shm

echo "[init] Waiting for Ollama at ${OLLAMA_BASE_URL}..."
until curl -sf "${OLLAMA_BASE_URL}/api/tags" > /dev/null; do
  sleep 2
done

echo "[init] Starting CRM Chaos Detector..."
exec uvicorn main:app --host 0.0.0.0 --port 8000 --workers 1