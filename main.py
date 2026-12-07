import asyncio
import logging
import random
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

import db
import loop_engine

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)

HEARTBEAT_INTERVAL_SECONDS = 45

sim_task: asyncio.Task | None = None
sim_running: bool = False

SAMPLE_BURSTS = [
    (
        "MobileCheckout",
        [
            "Payment gateway returns HTTP 502 on iOS checkout",
            "Checkout button spins forever and fails with 502 bad gateway",
            "Users seeing 502 error when submitting mobile cart payment",
            "Mobile payment service throwing 502 during checkout confirmation",
        ],
    ),
    (
        "PortalAuth",
        [
            "SSO login times out with 504 gateway timeout on web portal",
            "Customer portal login hangs and returns 504 timeout",
            "Authentication callback failing with 504 error for enterprise users",
            "Users unable to sign in due to 504 timeout on auth service",
        ],
    ),
    (
        "BillingSync",
        [
            "Invoice sync job failing with connection refused to billing DB",
            "Nightly billing sync throwing database connection refused error",
            "CRM billing export unable to connect to database (connection refused)",
            "Subscription renewal sync failing with connection refused",
        ],
    ),
]

SAMPLE_NOISE_TICKETS = [
    ("MobileCheckout", "Customer asking how to apply a promo code at checkout"),
    ("MobileCheckout", "User wants to update saved shipping address on profile"),
    ("MobileCheckout", "Question about Apple Pay availability in Malaysia"),
    ("PortalAuth", "User forgot password and requested a reset link"),
    ("PortalAuth", "Admin asking how to add a new team member seat"),
    ("PortalAuth", "Request to enable 2FA via authenticator app"),
    ("BillingSync", "Customer requesting a PDF copy of last month's invoice"),
    ("BillingSync", "Inquiry about switching from monthly to annual billing"),
    ("BillingSync", "Request to update company tax ID on future receipts"),
    ("CustomerSupport", "Feature request: add dark mode to the customer dashboard"),
    ("CustomerSupport", "User asking for API rate limit documentation"),
    ("CustomerSupport", "General question about exporting reports to CSV"),
]


class TicketWebhook(BaseModel):
    external_id: str = Field(..., examples=["CRM-1001"])
    app_name: str = Field(..., examples=["MobileCheckout"])
    description: str = Field(..., examples=["Payment screen hangs with 504 gateway timeout when clicking Pay"])


@asynccontextmanager
async def lifespan(app: FastAPI):
    global sim_task, sim_running
    # Detect embedding dimension dynamically on boot and initialize SQLite Spine
    sample_vec = await loop_engine.embed_text("healthcheck")
    db.init_db(embed_dim=len(sample_vec))

    scheduler = AsyncIOScheduler()
    scheduler.add_job(
        loop_engine.run_heartbeat_cycle,
        trigger=IntervalTrigger(seconds=HEARTBEAT_INTERVAL_SECONDS),
        id="chaos_rolling_beat",
        max_instances=1,
        coalesce=True,
        next_run_time=datetime.now(timezone.utc),
    )
    scheduler.start()
    try:
        yield
    finally:
        sim_running = False
        if sim_task and not sim_task.done():
            sim_task.cancel()
            try:
                await sim_task
            except asyncio.CancelledError:
                pass
        sim_task = None
        scheduler.shutdown()


app = FastAPI(title="CRM Chaos Detector", lifespan=lifespan)


@app.post("/webhook/ticket")
async def ingest_crm_ticket(ticket: TicketWebhook):
    vec = await loop_engine.embed_text(ticket.description)
    row_id = db.insert_ticket(
        external_id=ticket.external_id,
        app_name=ticket.app_name,
        description=ticket.description,
        embedding=vec,
    )
    return {"status": "ingested", "id": row_id, "external_id": ticket.external_id}


@app.post("/trigger-beat")
async def trigger_beat_now():
    """Force an immediate rolling-window check (handy for live demos)."""
    return await loop_engine.run_heartbeat_cycle()


@app.get("/tickets")
def list_tickets():
    with db.get_conn() as conn:
        rows = conn.execute(
            "SELECT id, external_id, app_name, description, created_at FROM tickets ORDER BY id DESC LIMIT 50"
        ).fetchall()
        return [dict(r) for r in rows]


@app.get("/incidents")
def list_incidents():
    with db.get_conn() as conn:
        rows = conn.execute("SELECT * FROM incidents ORDER BY id DESC LIMIT 20").fetchall()
        return [dict(r) for r in rows]


@app.get("/beats")
def list_beats():
    with db.get_conn() as conn:
        rows = conn.execute("SELECT * FROM beat_runs ORDER BY id DESC LIMIT 20").fetchall()
        return [dict(r) for r in rows]


@app.get("/", response_class=HTMLResponse)
def dashboard():
    return """
    <!DOCTYPE html>
    <html lang="en">
    <head>
      <meta charset="UTF-8">
      <title>CRM Chaos Detector — Live Loop Monitor</title>
      <style>
        body { font-family: system-ui, sans-serif; background: #0f172a; color: #e2e8f0; margin: 0; padding: 24px; }
        .header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 24px; gap: 16px; flex-wrap: wrap; }
        .controls { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
        h1 { margin: 0; font-size: 22px; color: #38bdf8; }
        h3 { margin-top: 0; color: #f8fafc; }
        button { background: #0284c7; color: white; border: none; padding: 10px 16px; border-radius: 6px; cursor: pointer; font-weight: 600; }
        button:hover { background: #0369a1; }
        button:disabled { opacity: 0.45; cursor: not-allowed; }
        .btn-start { background: #16a34a; }
        .btn-start:hover:not(:disabled) { background: #15803d; }
        .btn-stop { background: #dc2626; }
        .btn-stop:hover:not(:disabled) { background: #b91c1c; }
        .sim-pill { font-family: monospace; font-size: 12px; padding: 6px 10px; border-radius: 999px; background: #1e293b; border: 1px solid #475569; color: #cbd5e1; }
        .sim-running { border-color: #22c55e; color: #86efac; }
        .grid { display: grid; grid-template-columns: 1.5fr 1fr 1.5fr; gap: 20px; align-items: start; }
        .card { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 14px; margin-bottom: 12px; }
        .badge { display: inline-block; padding: 3px 8px; border-radius: 4px; font-size: 11px; font-weight: 700; }
        .ALERT_FIRED { background: #dc2626; color: white; }
        .NEEDS_HUMAN_REVIEW { background: #d97706; color: white; }
        .app-pill { background: #0f172a; border: 1px solid #475569; color: #7dd3fc; padding: 2px 7px; border-radius: 999px; font-size: 11px; font-weight: 600; }
        .meta { font-size: 12px; color: #94a3b8; margin-top: 6px; }
        .beat { font-family: monospace; font-size: 12px; padding: 8px 0; border-bottom: 1px solid #334155; }
        .beat:last-child { border-bottom: none; }
        .ticket-desc { font-size: 13px; margin: 6px 0; color: #cbd5e1; }
        .scroll-panel {
          max-height: 75vh;
          overflow-y: auto;
          padding-right: 6px;
        }
        .scroll-panel::-webkit-scrollbar {
          width: 6px;
        }
        .scroll-panel::-webkit-scrollbar-track {
          background: #0f172a;
          border-radius: 4px;
        }
        .scroll-panel::-webkit-scrollbar-thumb {
          background: #475569;
          border-radius: 4px;
        }
        .scroll-panel::-webkit-scrollbar-thumb:hover {
          background: #64748b;
        }
      </style>
    </head>
    <body>
      <div class="header">
        <div>
          <h1>🔄 CRM Chaos Detector — Live SQLite Spine & Alert Monitor</h1>
          <div class="meta">Auto-refreshing every 3s · Tables: tickets, incidents, beat_runs</div>
        </div>
        <div class="controls">
          <span id="sim-status" class="sim-pill">Sim: Stopped</span>
          <button id="btn-start" class="btn-start" onclick="startSimulation()">▶ Start Simulation</button>
          <button id="btn-stop" class="btn-stop" onclick="stopSimulation()" disabled>⏹ Stop Simulation</button>
          <button onclick="triggerBeat()">⚡ Force Heartbeat Now</button>
        </div>
      </div>
      <div class="grid">
        <div>
          <h3>🚨 Alerts & Escalations (incidents)</h3>
          <div id="incidents" class="scroll-panel">Loading...</div>
        </div>
        <div>
          <h3>🫀 Heartbeat Audit Log (beat_runs)</h3>
          <div class="card scroll-panel" id="beats">Loading...</div>
        </div>
        <div>
          <h3>🎫 Ingested CRM Tickets (tickets)</h3>
          <div id="tickets" class="scroll-panel">Loading...</div>
        </div>
      </div>
      <script>
        function renderSimState(running) {
          const badge = document.getElementById('sim-status');
          const startBtn = document.getElementById('btn-start');
          const stopBtn = document.getElementById('btn-stop');
          badge.textContent = running ? 'Sim: Running' : 'Sim: Stopped';
          badge.className = running ? 'sim-pill sim-running' : 'sim-pill';
          startBtn.disabled = running;
          stopBtn.disabled = !running;
        }

        async function refresh() {
          const [incRes, beatRes, tixRes, simRes] = await Promise.all([
            fetch('/incidents'),
            fetch('/beats'),
            fetch('/tickets'),
            fetch('/simulation/status')
          ]);
          const incidents = await incRes.json();
          const beats = await beatRes.json();
          const tickets = await tixRes.json();
          const sim = await simRes.json();

          renderSimState(Boolean(sim.running));

          document.getElementById('incidents').innerHTML = incidents.length === 0
            ? '<div class="card">No outages detected yet. System quiet.</div>'
            : incidents.map(i => `
              <div class="card">
                <div style="display:flex; justify-content:space-between; gap:8px;">
                  <strong>#${i.id} · ${i.app_name} (${i.affected_component})</strong>
                  <span class="badge ${i.status}">${i.status} · SEV ${i.severity}</span>
                </div>
                <p style="margin: 10px 0;">${i.summary}</p>
                <div class="meta">Cited Tickets: ${i.cited_ticket_ids} · Fired at: ${i.created_at}</div>
              </div>
            `).join('');

          document.getElementById('beats').innerHTML = beats.length === 0
            ? 'No beats recorded yet.'
            : beats.map(b => `
              <div class="beat">
                <strong>${b.ran_at.slice(11,19)} UTC</strong><br/>
                Clustered: ${b.window_tickets} · Action: <span style="color:#38bdf8">${b.action_taken}</span>
              </div>
            `).join('');

          document.getElementById('tickets').innerHTML = tickets.length === 0
            ? '<div class="card">No tickets ingested yet.</div>'
            : tickets.map(t => `
              <div class="card">
                <div style="display:flex; justify-content:space-between; align-items:center;">
                  <strong>#${t.id} · ${t.external_id}</strong>
                  <span class="app-pill">${t.app_name}</span>
                </div>
                <div class="ticket-desc">${t.description}</div>
                <div class="meta">Created: ${t.created_at}</div>
              </div>
            `).join('');
        }

        async function startSimulation() {
          await fetch('/simulation/start', { method: 'POST' });
          await refresh();
        }

        async function stopSimulation() {
          await fetch('/simulation/stop', { method: 'POST' });
          await refresh();
        }

        async function triggerBeat() {
          await fetch('/trigger-beat', { method: 'POST' });
          await refresh();
        }

        refresh();
        setInterval(refresh, 3000);
      </script>
    </body>
    </html>
    """


async def _simulation_loop(
    min_delay: float = 2.0,
    max_delay: float = 5.0,
    burst_start_chance: float = 0.2,
) -> None:
    """Simulates realistic CRM traffic: steady noise tickets with occasional staggered bursts."""
    global sim_running
    active_burst: list[tuple[str, str, str]] = []  # (external_id, app_name, description)

    try:
        while sim_running:
            # Start a new staggered burst occasionally when none is in progress
            if not active_burst and random.random() < burst_start_chance:
                app_name, descriptions = random.choice(SAMPLE_BURSTS)
                batch_id = uuid.uuid4().hex[:6]
                shuffled = list(descriptions)
                random.shuffle(shuffled)
                active_burst = [
                    (f"SIM-{batch_id}-{idx}", app_name, desc)
                    for idx, desc in enumerate(shuffled, start=1)
                ]

            # If a burst is active, interleave burst tickets (70%) with normal noise (30%)
            if active_burst and random.random() < 0.7:
                external_id, app_name, desc = active_burst.pop(0)
            else:
                app_name, desc = random.choice(SAMPLE_NOISE_TICKETS)
                external_id = f"CRM-{uuid.uuid4().hex[:6]}"

            vec = await loop_engine.embed_text(desc)
            db.insert_ticket(
                external_id=external_id,
                app_name=app_name,
                description=desc,
                embedding=vec,
            )

            await asyncio.sleep(random.uniform(min_delay, max_delay))
    except asyncio.CancelledError:
        pass
    finally:
        sim_running = False


@app.post("/simulation/start")
async def start_simulation():
    global sim_task, sim_running
    if sim_running and sim_task and not sim_task.done():
        return {"status": "already_running"}
    sim_running = True
    sim_task = asyncio.create_task(_simulation_loop())
    return {"status": "started"}


@app.post("/simulation/stop")
async def stop_simulation():
    global sim_task, sim_running
    sim_running = False
    if sim_task and not sim_task.done():
        sim_task.cancel()
        try:
            await sim_task
        except asyncio.CancelledError:
            pass
    sim_task = None
    return {"status": "stopped"}


@app.get("/simulation/status")
def simulation_status():
    return {"running": sim_running}