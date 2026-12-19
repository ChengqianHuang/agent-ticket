"""Transactional upgrades from the unversioned 0.2 SQLite layout."""

import json
import sqlite3

from .models import SchemaError, TicketValidationError

SCHEMA_VERSION = 5

_BASE = (
    """CREATE TABLE IF NOT EXISTS participants (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        kind TEXT NOT NULL,
        skills_json TEXT NOT NULL,
        created_at TEXT NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS tickets (
        id TEXT PRIMARY KEY,
        parent_id TEXT REFERENCES tickets(id),
        title TEXT NOT NULL,
        goal TEXT NOT NULL,
        context_json TEXT NOT NULL,
        created_by TEXT NOT NULL,
        assignee TEXT,
        waiting_for TEXT,
        pending_prompt TEXT,
        status TEXT NOT NULL,
        depth INTEGER NOT NULL,
        hops INTEGER NOT NULL,
        max_depth INTEGER NOT NULL,
        max_hops INTEGER NOT NULL,
        ttl_seconds INTEGER,
        expires_at TEXT,
        escalation_target TEXT,
        wake_parent_on_done INTEGER NOT NULL,
        version INTEGER NOT NULL,
        result_summary TEXT,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
    )""",
    """CREATE INDEX IF NOT EXISTS idx_tickets_status ON tickets(status)""",
    """CREATE INDEX IF NOT EXISTS idx_tickets_assignee ON tickets(assignee)""",
    """CREATE INDEX IF NOT EXISTS idx_tickets_waiting_for ON tickets(waiting_for)""",
    """CREATE INDEX IF NOT EXISTS idx_tickets_parent ON tickets(parent_id)""",
    """CREATE TABLE IF NOT EXISTS ticket_events (
        id TEXT PRIMARY KEY,
        ticket_id TEXT NOT NULL REFERENCES tickets(id) ON DELETE CASCADE,
        seq INTEGER NOT NULL,
        actor_id TEXT NOT NULL,
        event_type TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        created_at TEXT NOT NULL,
        UNIQUE(ticket_id, seq)
    )""",
    """CREATE INDEX IF NOT EXISTS idx_events_ticket_seq ON ticket_events(ticket_id, seq)""",
    """CREATE TABLE IF NOT EXISTS artifacts (
        id TEXT PRIMARY KEY,
        ticket_id TEXT NOT NULL REFERENCES tickets(id) ON DELETE CASCADE,
        name TEXT NOT NULL,
        mime_type TEXT NOT NULL,
        content TEXT NOT NULL,
        created_by TEXT NOT NULL,
        created_at TEXT NOT NULL
    )""",
    """CREATE INDEX IF NOT EXISTS idx_artifacts_ticket ON artifacts(ticket_id)""",
)

_EXECUTIONS = (
    """CREATE TABLE ticket_settings (
        singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
        durable INTEGER NOT NULL CHECK (durable IN (0, 1))
    )""",
    "INSERT INTO ticket_settings VALUES (1, 0)",
    """CREATE TABLE executions (
        id TEXT PRIMARY KEY,
        ticket_id TEXT NOT NULL REFERENCES tickets(id),
        assignee TEXT NOT NULL REFERENCES participants(id),
        ticket_version INTEGER NOT NULL,
        trigger_event_id TEXT NOT NULL UNIQUE REFERENCES ticket_events(id),
        through_seq INTEGER NOT NULL,
        processed_seq INTEGER,
        status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'succeeded', 'failed', 'cancelled')),
        created_at TEXT NOT NULL,
        finished_at TEXT,
        error TEXT
    )""",
    "CREATE UNIQUE INDEX one_pending ON executions(ticket_id) WHERE status = 'pending'",
    "CREATE UNIQUE INDEX one_running ON executions(ticket_id) WHERE status = 'running'",
    "CREATE INDEX pending_agents ON executions(assignee) WHERE status = 'pending'",
    "CREATE INDEX execution_history ON executions(ticket_id)",
    "ALTER TABLE ticket_events ADD COLUMN execution_id TEXT REFERENCES executions(id)",
    "ALTER TABLE artifacts ADD COLUMN execution_id TEXT REFERENCES executions(id)",
)


_RECOVERY = (
    "ALTER TABLE executions ADD COLUMN generation INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE executions ADD COLUMN lease_until REAL",
    "ALTER TABLE executions ADD COLUMN next_retry_at REAL",
    "ALTER TABLE executions ADD COLUMN max_attempts INTEGER",
    "ALTER TABLE ticket_events ADD COLUMN generation INTEGER",
    "ALTER TABLE artifacts ADD COLUMN generation INTEGER",
    """CREATE TABLE attempts (
        execution_id TEXT NOT NULL REFERENCES executions(id),
        generation INTEGER NOT NULL,
        worker_id TEXT NOT NULL,
        started_at REAL NOT NULL,
        finished_at REAL,
        outcome TEXT,
        error TEXT,
        PRIMARY KEY (execution_id, generation)
    )""",
    """CREATE TABLE effects (
        ticket_id TEXT NOT NULL REFERENCES tickets(id),
        effect_key TEXT NOT NULL,
        fingerprint TEXT NOT NULL,
        result_json TEXT NOT NULL,
        PRIMARY KEY (ticket_id, effect_key)
    )""",
    # Legacy workers had no effect keys. An operator must reconcile these before resuming.
    """UPDATE executions SET status = 'failed', error = 'Pre-lease execution requires reconciliation',
       finished_at = strftime('%Y-%m-%dT%H:%M:%f+00:00','now') WHERE status = 'running'""",
)


_REVIEW = (
    "ALTER TABLE tickets ADD COLUMN submitter_id TEXT",
    "ALTER TABLE tickets ADD COLUMN reviewer_id TEXT",
    "ALTER TABLE tickets ADD COLUMN review_revision INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE tickets ADD COLUMN review_artifact_id TEXT REFERENCES artifacts(id)",
    "ALTER TABLE tickets ADD COLUMN accepted_artifact_id TEXT REFERENCES artifacts(id)",
    "ALTER TABLE tickets ADD COLUMN review_suspended INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE artifacts ADD COLUMN revision INTEGER NOT NULL DEFAULT 1",
    """WITH numbered AS (
         SELECT id, ROW_NUMBER() OVER (PARTITION BY ticket_id, name ORDER BY rowid) AS rev
         FROM artifacts
       ) UPDATE artifacts SET revision = (SELECT rev FROM numbered WHERE numbered.id = artifacts.id)""",
    "CREATE UNIQUE INDEX artifact_revisions ON artifacts(ticket_id, name, revision)",
)


def _index_replies(conn: sqlite3.Connection) -> None:
    conn.execute("ALTER TABLE ticket_events ADD COLUMN request_version INTEGER")
    # Backfill by batches. Older SQLite builds may lack the JSON extension.
    cursor = 0
    while True:
        rows = conn.execute(
            """SELECT rowid, payload_json FROM ticket_events
               WHERE rowid > ? AND event_type = 'input_provided' ORDER BY rowid LIMIT 512""",
            (cursor,),
        ).fetchall()
        if not rows:
            break
        for cursor, payload in rows:
            version = json.loads(payload).get("request_version")
            if type(version) is int and 0 < version < 2**63:
                conn.execute(
                    "UPDATE ticket_events SET request_version = ? WHERE rowid = ?", (version, cursor)
                )
    conn.execute("""CREATE INDEX reply_lookup ON ticket_events(ticket_id, request_version, seq)
                    WHERE request_version IS NOT NULL""")
    conn.execute("""CREATE INDEX latest_input ON ticket_events(ticket_id, seq)
                    WHERE event_type = 'input_provided'""")


def _upgrade_approvals(conn: sqlite3.Connection) -> None:
    conn.execute("ALTER TABLE tickets ADD COLUMN approver_id TEXT")
    conn.execute("ALTER TABLE tickets ADD COLUMN approval_granted INTEGER CHECK(approval_granted IN (0,1))")
    # Legacy replies have no dedicated decision column. Preserve unresolved refusals
    # on active tickets, including when the last reply was just a clarification.
    rows = conn.execute(
        """SELECT e.ticket_id, e.actor_id, e.payload_json FROM ticket_events e
           JOIN tickets t ON t.id = e.ticket_id
           WHERE e.event_type = 'input_provided' AND t.status NOT IN ('done','cancelled','failed')
           ORDER BY e.ticket_id, e.seq"""
    )
    for ticket_id, actor, payload in rows:
        decision = json.loads(payload).get("approved")
        if decision is False:
            conn.execute(
                "UPDATE tickets SET approver_id=?, approval_granted=0 WHERE id=?", (actor, ticket_id)
            )
        elif decision is True:
            conn.execute(
                "UPDATE tickets SET approver_id=NULL, approval_granted=NULL WHERE id=? AND approver_id=?",
                (ticket_id, actor),
            )


def _version(conn: sqlite3.Connection) -> int:
    version = conn.execute("PRAGMA user_version").fetchone()[0]
    if not 0 <= version <= SCHEMA_VERSION:
        raise SchemaError(f"Unsupported SQLite schema version {version}")
    return version


def durable_enabled(conn: sqlite3.Connection) -> bool:
    row = conn.execute("SELECT durable FROM ticket_settings WHERE singleton = 1").fetchone()
    if row is None:
        raise SchemaError("Missing ticket scheduling settings")
    return bool(row[0])


def _check_legacy_layout(conn: sqlite3.Connection) -> None:
    # A zero user_version alone does not identify an agent-ticket database.
    tables = {
        row[0]
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
        )
    }
    if not tables:
        return
    expected = {
        "participants": "id name kind skills_json created_at",
        "tickets": (
            "id parent_id title goal context_json created_by assignee waiting_for pending_prompt "
            "status depth hops max_depth max_hops ttl_seconds expires_at escalation_target "
            "wake_parent_on_done version result_summary created_at updated_at"
        ),
        "ticket_events": "id ticket_id seq actor_id event_type payload_json created_at",
        "artifacts": "id ticket_id name mime_type content created_by created_at",
    }
    for table, names in expected.items():
        columns = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
        if table not in tables or not set(names.split()) <= columns:
            raise SchemaError(f"Unrecognized unversioned database layout for {table}")


def initialize(conn: sqlite3.Connection, durable: bool | None) -> bool:
    if durable is not None and type(durable) is not bool:
        raise TicketValidationError("durable must be a boolean or None")
    # Check before changing even the file's journal mode. Recheck after taking the write lock.
    _version(conn)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 5000")
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        version = _version(conn)
        if version == 0:
            _check_legacy_layout(conn)
            # executescript implicitly commits a pending transaction. Keep DDL individually reversible.
            for statement in _BASE + _EXECUTIONS:
                conn.execute(statement)
        if version < 2:
            for statement in _RECOVERY:
                conn.execute(statement)
        if version < 3:
            for statement in _REVIEW:
                conn.execute(statement)
        if version < 4:
            _index_replies(conn)
        if version < 5:
            _upgrade_approvals(conn)
        if version < SCHEMA_VERSION:
            conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
        if durable is True:
            conn.execute("UPDATE ticket_settings SET durable = 1 WHERE singleton = 1 AND durable = 0")
        enabled = durable_enabled(conn)
        if durable is False and enabled:
            raise SchemaError("Durable scheduling is enabled for this database")
    return enabled
