import json
import logging
import os
import re
import time
import httpx
from pydantic import BaseModel, Field, ValidationError

import db

logger = logging.getLogger("chaos.loop")

OLLAMA_BASE_URL = os.getenv("OLLAMA_BASE_URL", "http://ollama:11434")
LLM_MODEL = os.getenv("LLM_MODEL", "lfm3:1.7b")
EMBED_MODEL = os.getenv("EMBED_MODEL", "nomic-embed-text")
SIMILARITY_THRESHOLD = float(os.getenv("SIMILARITY_THRESHOLD", "0.78"))
ALERT_THRESHOLD = int(os.getenv("ALERT_THRESHOLD", "4"))
COOLDOWN_MINUTES = int(os.getenv("COOLDOWN_MINUTES", "1"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "2"))
WINDOW_SECONDS = float(os.getenv("WINDOW_SECONDS", "120.0"))
OLLAMA_NUM_CTX = int(os.getenv("OLLAMA_NUM_CTX", "2048"))
OLLAMA_NUM_PREDICT = int(os.getenv("OLLAMA_NUM_PREDICT", "300"))

PLACEHOLDER_COMPONENTS = {
    "",
    "string",
    "unknown",
    "unknown-needs-human",
    "n/a",
    "none",
    "component",
    "service",
    "module",
}

PLACEHOLDER_SUMMARIES = {
    "",
    "string",
    "summary",
    "1-2 sentence summary",
}


class TicketBurstVerdict(BaseModel):
    is_burst_alert: bool = Field(description="True if the burst indicates a coordinated failure spike")
    affected_component: str = Field(description="Short kebab-case name of the failing service or module")
    severity: int = Field(ge=1, le=5, description="1=low impact, 5=critical burst")
    summary: str = Field(description="Concise 1-2 sentence summary of the exact failure in the tickets")


def _fallback_component(app_name: str) -> str:
    """Convert CamelCase app_name (e.g. BillingSync) into a clean kebab-case fallback."""
    kebab = re.sub(r"(?<!^)(?=[A-Z])", "-", app_name).lower()
    kebab = re.sub(r"[^a-z0-9-]+", "-", kebab).strip("-")
    return f"{kebab}-service" if kebab else "core-service"


async def embed_text(text: str) -> list[float]:
    async with httpx.AsyncClient(timeout=30.0) as client:
        resp = await client.post(
            f"{OLLAMA_BASE_URL}/api/embed",
            json={"model": EMBED_MODEL, "input": f"clustering: {text}"},
        )
        resp.raise_for_status()
        return resp.json()["embeddings"][0]


async def call_maker_llm(app_name: str, tickets: list[dict], feedback_error: str | None = None) -> str:
    """Maker Agent: Summarizes a ticket burst into JSON using lfm3:1.7b."""
    burst_lines = "\n".join(f"- {t['description']}" for t in tickets[:10])
    prompt = (
        f"App: {app_name}\n"
        f"Burst Tickets ({len(tickets)} in window):\n{burst_lines}\n\n"
        "Analyze ONLY the tickets above and return JSON matching the schema:\n"
        "- is_burst_alert: true if this is a real outage spike\n"
        "- affected_component: short kebab-case name of the failing service\n"
        "- severity: integer 1 to 5\n"
        "- summary: 1-2 sentences describing the exact error"
    )
    if feedback_error:
        prompt += f"\n\nPrevious attempt failed check: {feedback_error}. Fix this strictly."

    payload = {
        "model": LLM_MODEL,
        "messages": [
            {
                "role": "system",
                "content": "You triage CRM ticket bursts into compact, accurate JSON based strictly on the provided tickets.",
            },
            {"role": "user", "content": prompt},
        ],
        "format": TicketBurstVerdict.model_json_schema(),
        "think": False,
        "stream": False,
        "keep_alive": "10m",
        "options": {
            "temperature": 0.1,
            "num_ctx": OLLAMA_NUM_CTX,
            "num_predict": OLLAMA_NUM_PREDICT,
        },
    }

    t0 = time.monotonic()
    logger.info(f"[Maker] Calling {LLM_MODEL} for '{app_name}' ({len(tickets)} tickets)...")
    async with httpx.AsyncClient(timeout=600.0) as client:
        resp = await client.post(f"{OLLAMA_BASE_URL}/api/chat", json=payload)
        resp.raise_for_status()
        data = resp.json()

    elapsed = time.monotonic() - t0
    message = data.get("message") or {}
    content = (message.get("content") or "").strip()
    if not content and message.get("thinking"):
        content = str(message["thinking"]).strip()
    logger.info(f"[Maker] {LLM_MODEL} responded in {elapsed:.1f}s (len={len(content)})")
    return content


def _extract_json_object(raw: str) -> str | None:
    text = raw.strip()
    if not text:
        return None

    fenced = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", text, flags=re.DOTALL)
    if fenced:
        return fenced.group(1)

    decoder = json.JSONDecoder()
    for idx, ch in enumerate(text):
        if ch == "{":
            try:
                obj, _ = decoder.raw_decode(text[idx:])
                if isinstance(obj, dict):
                    return json.dumps(obj)
            except json.JSONDecodeError:
                continue

    return None


def run_deterministic_checker(
    raw_json: str, app_name: str
) -> tuple[TicketBurstVerdict | None, str | None]:
    """Read-only Checker: Verifies burst JSON schema and summary quality."""
    if not raw_json:
        return None, "Empty response returned; output a valid JSON object matching the schema."

    extracted = _extract_json_object(raw_json)
    if not extracted:
        return None, "No JSON object found in response; return a JSON object matching the schema."

    try:
        verdict = TicketBurstVerdict.model_validate_json(extracted)
    except ValidationError as exc:
        return None, f"JSON schema error: {exc.errors()[0]['msg']}"

    cleaned_component = verdict.affected_component.strip()
    if cleaned_component.lower() in PLACEHOLDER_COMPONENTS or cleaned_component.startswith("<"):
        verdict.affected_component = _fallback_component(app_name)
    else:
        verdict.affected_component = cleaned_component

    cleaned_summary = verdict.summary.strip()
    if (
        len(cleaned_summary) < 15
        or cleaned_summary.lower() in PLACEHOLDER_SUMMARIES
        or cleaned_summary.startswith("<")
    ):
        return None, "Write a genuine 1-2 sentence summary of the actual ticket failure, not a placeholder."

    verdict.summary = cleaned_summary
    return verdict, None


async def evaluate_cluster_with_loop(cluster: dict) -> str:
    """Inner Maker-Checker verification loop for a detected ticket burst."""
    app_name = cluster["app_name"]
    tickets = cluster["tickets"]
    cited_ids = sorted({t["external_id"] for t in tickets})

    if db.has_recent_alert(app_name, COOLDOWN_MINUTES):
        logger.info(f"[Spine] Suppressing duplicate burst alert for '{app_name}' (cooldown active).")
        return f"suppressed:{app_name}"

    feedback: str | None = None
    for attempt in range(1, MAX_RETRIES + 2):
        raw_output = await call_maker_llm(app_name, tickets, feedback)
        verdict, error = run_deterministic_checker(raw_output, app_name)

        if verdict is not None:
            if not verdict.is_burst_alert:
                logger.info(f"[Checker PASS] Burst for '{app_name}' marked non-alert.")
                return f"benign:{app_name}"

            inc_id = db.record_incident(
                app_name=app_name,
                component=verdict.affected_component,
                severity=verdict.severity,
                summary=verdict.summary,
                ticket_ids=cited_ids,
                status="ALERT_FIRED",
            )
            logger.warning(
                f"🚨 [BURST ALERT #{inc_id}] App={app_name} | Component={verdict.affected_component} "
                f"| Sev={verdict.severity} | Summary={verdict.summary} | Tickets={cited_ids}"
            )
            return f"alert_fired:{app_name}:#{inc_id}"

        preview = repr(raw_output[:300]) if raw_output else "<EMPTY>"
        logger.warning(
            f"[Checker FAIL] Attempt {attempt}/{MAX_RETRIES + 1} for '{app_name}': {error} | raw={preview}"
        )
        feedback = error

    inc_id = db.record_incident(
        app_name=app_name,
        component="unknown-needs-human",
        severity=3,
        summary=f"[UNVERIFIED BURST] {len(tickets)} similar tickets in burst; LLM failed verification.",
        ticket_ids=cited_ids,
        status="NEEDS_HUMAN_REVIEW",
    )
    logger.error(f"⚠️ [FAIL LOUD #{inc_id}] Ceiling hit for '{app_name}'. Escalated burst {cited_ids}.")
    return f"fail_loud:{app_name}:#{inc_id}"


async def run_heartbeat_cycle() -> dict:
    """Outer Heartbeat Loop: Scans the rolling window for ticket bursts."""
    try:
        clusters = db.find_spike_clusters(
            window_seconds=WINDOW_SECONDS,
            sim_threshold=SIMILARITY_THRESHOLD,
            min_count=ALERT_THRESHOLD,
        )

        if not clusters:
            db.log_beat(window_tickets=0, action_taken="idle_below_threshold")
            logger.info("[Heartbeat] No ticket burst in window — LLM kept idle.")
            return {"clusters_found": 0, "actions": ["idle_below_threshold"]}

        actions = []
        total_clustered = 0
        for cluster in clusters:
            total_clustered += len(cluster["tickets"])
            action = await evaluate_cluster_with_loop(cluster)
            actions.append(action)

        summary_action = ";".join(actions)
        db.log_beat(window_tickets=total_clustered, action_taken=summary_action)
        return {"clusters_found": len(clusters), "actions": actions}
    except Exception as exc:
        logger.exception(f"[Heartbeat] Cycle failed: {exc}")
        try:
            db.log_beat(window_tickets=0, action_taken=f"error:{type(exc).__name__}")
        except Exception:
            pass
        return {"clusters_found": 0, "actions": [f"error:{type(exc).__name__}"]}