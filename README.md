# CRM Triage Loop Engineering

CRM Chaos Detector: a loop-engineered triage service that watches a stream of CRM support tickets, spots **bursts of semantically similar tickets** (likely outages), and uses a small local LLM to turn each burst into a verified incident alert.

![CRM Chaos Detector dashboard](crm-triage.png)

## How it works

Two nested loops:

1. **Outer heartbeat loop** (APScheduler, every 45s, or `POST /trigger-beat`)
   - Scans tickets in a rolling window (`WINDOW_SECONDS`) using sqlite-vec embedding similarity.
   - Clusters per app; a cluster with at least `ALERT_THRESHOLD` tickets above `SIMILARITY_THRESHOLD` is a burst.
   - No burst means the LLM stays idle (`idle_below_threshold`).
2. **Inner Maker-Checker loop** (per burst)
   - **Maker**: `lfm3:1.7b` via Ollama summarises the burst into JSON (`is_burst_alert`, `affected_component`, `severity` 1-5, `summary`) using schema-constrained output.
   - **Checker**: deterministic, read-only validation (JSON extraction, Pydantic schema, placeholder/summary quality). Failures are fed back to the Maker as feedback, up to `MAX_RETRIES` retries.
   - **Pass**: records an `ALERT_FIRED` incident citing the ticket IDs (or `benign` if not an alert).
   - **Fail loud**: after retries are exhausted, records a `NEEDS_HUMAN_REVIEW` incident.
   - **Cooldown**: duplicate alerts for the same app are suppressed for `COOLDOWN_MINUTES`.

State lives in SQLite (`tickets`, `ticket_vec`, `incidents`, `beat_runs`), wiped on each container start for a fresh demo.

## Stack

FastAPI, APScheduler, SQLite + sqlite-vec, Ollama (`lfm3:1.7b` for generation, `nomic-embed-text` for embeddings), Docker Compose.

## Run

Local GGUF models live in `models/` (mounted into the Ollama container). The GGUF files are not in git (size limits); download them first:

```bash
./models/download.sh
```

Then create them in Ollama:

```bash
docker compose up -d ollama
docker exec chaos-ollama ollama create lfm3:1.7b -f /models/Modelfile.lfm3
docker exec chaos-ollama ollama create nomic-embed-text -f /models/Modelfile.embed

docker compose up -d --build chaos-detector
```

Open the dashboard at http://localhost:8000. It auto-refreshes every 3s and has **Start/Stop Simulation** (random noise tickets plus staggered bursts) and **Force Heartbeat Now** buttons.

## API

| Method | Path | Purpose |
| --- | --- | --- |
| POST | `/webhook/ticket` | Ingest a ticket `{external_id, app_name, description}` |
| POST | `/trigger-beat` | Run a heartbeat check now |
| GET | `/tickets` `/incidents` `/beats` | Latest tickets, incidents, heartbeat runs |
| POST | `/simulation/start` `/simulation/stop` | Control the traffic simulator |
| GET | `/simulation/status` | Simulator state |
| GET | `/` | Live dashboard |

## Configuration (env vars, see `docker-compose.yml`)

| Variable | Compose value | Meaning |
| --- | --- | --- |
| `OLLAMA_BASE_URL` | `http://ollama:11434` | Ollama endpoint |
| `LLM_MODEL` / `EMBED_MODEL` | `lfm3:1.7b` / `nomic-embed-text` | Models used |
| `SQLITE_DB_PATH` | `/data/chaos.db` | Database file |
| `WINDOW_SECONDS` | `120` | Rolling window size |
| `SIMILARITY_THRESHOLD` | `0.65` | Cluster similarity cutoff |
| `ALERT_THRESHOLD` | `4` | Min tickets to count as a burst |
| `COOLDOWN_MINUTES` | `1` | Alert suppression per app |
| `MAX_RETRIES` | `2` | Maker retries after checker failure |
| `OLLAMA_NUM_PREDICT` / `OLLAMA_NUM_CTX` | `700` / `2048` | LLM token limits |
