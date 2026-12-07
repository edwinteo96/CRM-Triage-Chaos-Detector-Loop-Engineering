import os
import sqlite3
import struct
from datetime import datetime, timedelta, timezone
import sqlite_vec

DB_PATH = os.getenv("SQLITE_DB_PATH", "/data/chaos.db")


def serialize_f32(vector: list[float]) -> bytes:
    """Pack float list into raw little-endian float32 bytes for sqlite-vec."""
    return struct.pack(f"{len(vector)}f", *vector)


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.enable_load_extension(True)
    sqlite_vec.load(conn)
    conn.enable_load_extension(False)
    return conn


def init_db(embed_dim: int = 768) -> None:
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    with get_conn() as conn:
        conn.executescript(f"""
            CREATE TABLE IF NOT EXISTS tickets (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                external_id TEXT NOT NULL,
                app_name TEXT NOT NULL,
                description TEXT NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE VIRTUAL TABLE IF NOT EXISTS ticket_vec USING vec0(
                ticket_id INTEGER PRIMARY KEY,
                embedding float[{embed_dim}] distance_metric=cosine
            );

            CREATE TABLE IF NOT EXISTS incidents (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                app_name TEXT NOT NULL,
                affected_component TEXT NOT NULL,
                severity INTEGER NOT NULL,
                summary TEXT NOT NULL,
                cited_ticket_ids TEXT NOT NULL,
                status TEXT NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS beat_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ran_at TEXT NOT NULL,
                window_tickets INTEGER NOT NULL,
                action_taken TEXT NOT NULL
            );
        """)


def insert_ticket(external_id: str, app_name: str, description: str, embedding: list[float]) -> int:
    now_iso = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        cur = conn.execute(
            "INSERT INTO tickets (external_id, app_name, description, created_at) VALUES (?, ?, ?, ?)",
            (external_id, app_name, description, now_iso),
        )
        ticket_id = cur.lastrowid
        conn.execute(
            "INSERT INTO ticket_vec (ticket_id, embedding) VALUES (?, ?)",
            (ticket_id, serialize_f32(embedding)),
        )
        return ticket_id


def find_spike_clusters(
    window_seconds: float = 900.0,
    sim_threshold: float = 0.78,
    min_count: int = 4,
) -> list[dict]:
    """
    Finds semantic clusters of tickets inside the rolling window where cosine similarity >= sim_threshold.
    sqlite-vec cosine distance = 1 - cosine_similarity.
    """
    cutoff = (datetime.now(timezone.utc) - timedelta(seconds=window_seconds)).isoformat()
    max_distance = 1.0 - sim_threshold

    with get_conn() as conn:
        recent = conn.execute(
            "SELECT id, external_id, app_name, description FROM tickets WHERE created_at >= ? ORDER BY id DESC",
            (cutoff,),
        ).fetchall()

        if len(recent) < min_count:
            return []

        recent_ids = {r["id"]: dict(r) for r in recent}
        visited: set[int] = set()
        clusters: list[dict] = []

        for seed_id, seed_row in recent_ids.items():
            if seed_id in visited:
                continue

            vec_row = conn.execute(
                "SELECT embedding FROM ticket_vec WHERE ticket_id = ?", (seed_id,)
            ).fetchone()
            if not vec_row:
                continue

            neighbors = conn.execute(
                """
                SELECT ticket_id, distance
                FROM ticket_vec
                WHERE embedding MATCH ? AND k = 50
                """,
                (vec_row["embedding"],),
            ).fetchall()

            cluster_members = [
                recent_ids[n["ticket_id"]]
                for n in neighbors
                if n["ticket_id"] in recent_ids
                and n["distance"] <= max_distance
                and recent_ids[n["ticket_id"]]["app_name"] == seed_row["app_name"]
            ]

            if len(cluster_members) >= min_count:
                for m in cluster_members:
                    visited.add(m["id"])
                clusters.append({
                    "app_name": seed_row["app_name"],
                    "tickets": cluster_members,
                })

        return clusters


def has_recent_alert(app_name: str, cooldown_minutes: int) -> bool:
    cutoff = (datetime.now(timezone.utc) - timedelta(minutes=cooldown_minutes)).isoformat()
    with get_conn() as conn:
        row = conn.execute(
            "SELECT 1 FROM incidents WHERE app_name = ? AND created_at >= ? LIMIT 1",
            (app_name, cutoff),
        ).fetchone()
        return row is not None


def record_incident(app_name: str, component: str, severity: int, summary: str, ticket_ids: list[str], status: str) -> int:
    now_iso = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        cur = conn.execute(
            """
            INSERT INTO incidents (app_name, affected_component, severity, summary, cited_ticket_ids, status, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (app_name, component, severity, summary, ",".join(ticket_ids), status, now_iso),
        )
        return cur.lastrowid


def log_beat(window_tickets: int, action_taken: str) -> None:
    now_iso = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        conn.execute(
            "INSERT INTO beat_runs (ran_at, window_tickets, action_taken) VALUES (?, ?, ?)",
            (now_iso, window_tickets, action_taken),
        )