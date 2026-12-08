"""Storage protocol and default SQLite backend with optimistic locking."""

from __future__ import annotations

import json
import sqlite3
import threading
import uuid
from pathlib import Path
from typing import Any, Protocol

from .models import (
    Artifact,
    ConcurrencyError,
    EventType,
    NotFoundError,
    Participant,
    ParticipantKind,
    TERMINAL_STATUSES,
    Ticket,
    TicketEvent,
    TicketStatus,
    utc_now_iso,
)


class TicketStore(Protocol):
    """Storage interface allowing pluggable persistence backends."""

    def save_participant(self, participant: Participant) -> Participant: ...

    def get_participant(self, participant_id: str) -> Participant | None: ...

    def list_participants(self) -> list[Participant]: ...

    def create_ticket(self, ticket: Ticket, initial_event: TicketEvent) -> Ticket: ...

    def get_ticket(self, ticket_id: str) -> Ticket | None: ...

    def list_tickets(
        self,
        *,
        status: TicketStatus | None = None,
        assignee: str | None = None,
        waiting_for: str | None = None,
        parent_id: str | None = None,
    ) -> list[Ticket]: ...

    def list_inbox(self, participant_id: str) -> list[Ticket]: ...

    def update_ticket(
        self,
        ticket: Ticket,
        *,
        expected_version: int,
        event: TicketEvent,
    ) -> Ticket: ...

    def append_event(
        self,
        ticket_id: str,
        actor_id: str,
        event_type: EventType,
        payload: dict[str, Any] | None = None,
    ) -> TicketEvent: ...

    def list_events(self, ticket_id: str) -> list[TicketEvent]: ...

    def add_artifact(self, artifact: Artifact, event: TicketEvent) -> Artifact: ...

    def list_artifacts(self, ticket_id: str) -> list[Artifact]: ...

    def list_expired_tickets(self, now_iso: str) -> list[Ticket]: ...

    def close(self) -> None: ...


class SQLiteTicketStore:
    """Zero-dependency SQLite ticket store with thread safety and optimistic locking."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self._db_path = str(db_path)
        if self._db_path != ":memory:":
            Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self._db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            if self._db_path != ":memory:":
                self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA foreign_keys=ON;")
            self._conn.execute("PRAGMA busy_timeout=5000;")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS participants (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    skills_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS tickets (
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
                );

                CREATE INDEX IF NOT EXISTS idx_tickets_status ON tickets(status);
                CREATE INDEX IF NOT EXISTS idx_tickets_assignee ON tickets(assignee);
                CREATE INDEX IF NOT EXISTS idx_tickets_waiting_for ON tickets(waiting_for);
                CREATE INDEX IF NOT EXISTS idx_tickets_parent ON tickets(parent_id);

                CREATE TABLE IF NOT EXISTS ticket_events (
                    id TEXT PRIMARY KEY,
                    ticket_id TEXT NOT NULL REFERENCES tickets(id) ON DELETE CASCADE,
                    seq INTEGER NOT NULL,
                    actor_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    UNIQUE(ticket_id, seq)
                );

                CREATE INDEX IF NOT EXISTS idx_events_ticket_seq ON ticket_events(ticket_id, seq);

                CREATE TABLE IF NOT EXISTS artifacts (
                    id TEXT PRIMARY KEY,
                    ticket_id TEXT NOT NULL REFERENCES tickets(id) ON DELETE CASCADE,
                    name TEXT NOT NULL,
                    mime_type TEXT NOT NULL,
                    content TEXT NOT NULL,
                    created_by TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_artifacts_ticket ON artifacts(ticket_id);
                """
            )
            self._conn.commit()

    @staticmethod
    def _row_to_participant(row: sqlite3.Row) -> Participant:
        return Participant(
            id=row["id"],
            name=row["name"],
            kind=ParticipantKind(row["kind"]),
            skills=json.loads(row["skills_json"]),
            created_at=row["created_at"],
        )

    @staticmethod
    def _row_to_ticket(row: sqlite3.Row) -> Ticket:
        return Ticket(
            id=row["id"],
            parent_id=row["parent_id"],
            title=row["title"],
            goal=row["goal"],
            context=json.loads(row["context_json"]),
            created_by=row["created_by"],
            assignee=row["assignee"],
            waiting_for=row["waiting_for"],
            pending_prompt=row["pending_prompt"],
            status=TicketStatus(row["status"]),
            depth=row["depth"],
            hops=row["hops"],
            max_depth=row["max_depth"],
            max_hops=row["max_hops"],
            ttl_seconds=row["ttl_seconds"],
            expires_at=row["expires_at"],
            escalation_target=row["escalation_target"],
            wake_parent_on_done=bool(row["wake_parent_on_done"]),
            version=row["version"],
            result_summary=row["result_summary"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    @staticmethod
    def _row_to_event(row: sqlite3.Row) -> TicketEvent:
        return TicketEvent(
            id=row["id"],
            ticket_id=row["ticket_id"],
            seq=row["seq"],
            actor_id=row["actor_id"],
            event_type=EventType(row["event_type"]),
            payload=json.loads(row["payload_json"]),
            created_at=row["created_at"],
        )

    @staticmethod
    def _row_to_artifact(row: sqlite3.Row) -> Artifact:
        return Artifact(
            id=row["id"],
            ticket_id=row["ticket_id"],
            name=row["name"],
            mime_type=row["mime_type"],
            content=row["content"],
            created_by=row["created_by"],
            created_at=row["created_at"],
        )

    def _next_seq(self, ticket_id: str) -> int:
        row = self._conn.execute(
            "SELECT COALESCE(MAX(seq), 0) + 1 AS next_seq FROM ticket_events WHERE ticket_id = ?",
            (ticket_id,),
        ).fetchone()
        return int(row["next_seq"])

    def _insert_event(self, event: TicketEvent) -> TicketEvent:
        seq = self._next_seq(event.ticket_id)
        stored = TicketEvent(
            id=event.id,
            ticket_id=event.ticket_id,
            seq=seq,
            actor_id=event.actor_id,
            event_type=event.event_type,
            payload=dict(event.payload),
            created_at=event.created_at,
        )
        self._conn.execute(
            """
            INSERT INTO ticket_events (id, ticket_id, seq, actor_id, event_type, payload_json, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                stored.id,
                stored.ticket_id,
                stored.seq,
                stored.actor_id,
                stored.event_type.value,
                json.dumps(stored.payload, ensure_ascii=False),
                stored.created_at,
            ),
        )
        return stored

    def save_participant(self, participant: Participant) -> Participant:
        with self._lock:
            with self._conn:
                self._conn.execute(
                    """
                    INSERT INTO participants (id, name, kind, skills_json, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(id) DO UPDATE SET
                        name = excluded.name,
                        kind = excluded.kind,
                        skills_json = excluded.skills_json
                    """,
                    (
                        participant.id,
                        participant.name,
                        participant.kind.value,
                        json.dumps(participant.skills, ensure_ascii=False),
                        participant.created_at,
                    ),
                )
        return participant

    def get_participant(self, participant_id: str) -> Participant | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM participants WHERE id = ?", (participant_id,)
            ).fetchone()
            return self._row_to_participant(row) if row else None

    def list_participants(self) -> list[Participant]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM participants ORDER BY kind, id"
            ).fetchall()
            return [self._row_to_participant(r) for r in rows]

    def create_ticket(self, ticket: Ticket, initial_event: TicketEvent) -> Ticket:
        with self._lock:
            with self._conn:
                self._conn.execute(
                    """
                    INSERT INTO tickets (
                        id, parent_id, title, goal, context_json, created_by,
                        assignee, waiting_for, pending_prompt, status, depth, hops,
                        max_depth, max_hops, ttl_seconds, expires_at,
                        escalation_target, wake_parent_on_done, version,
                        result_summary, created_at, updated_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        ticket.id,
                        ticket.parent_id,
                        ticket.title,
                        ticket.goal,
                        json.dumps(ticket.context, ensure_ascii=False),
                        ticket.created_by,
                        ticket.assignee,
                        ticket.waiting_for,
                        ticket.pending_prompt,
                        ticket.status.value,
                        ticket.depth,
                        ticket.hops,
                        ticket.max_depth,
                        ticket.max_hops,
                        ticket.ttl_seconds,
                        ticket.expires_at,
                        ticket.escalation_target,
                        1 if ticket.wake_parent_on_done else 0,
                        ticket.version,
                        ticket.result_summary,
                        ticket.created_at,
                        ticket.updated_at,
                    ),
                )
                self._insert_event(initial_event)
            row = self._conn.execute(
                "SELECT * FROM tickets WHERE id = ?", (ticket.id,)
            ).fetchone()
            return self._row_to_ticket(row)

    def get_ticket(self, ticket_id: str) -> Ticket | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM tickets WHERE id = ?", (ticket_id,)
            ).fetchone()
            return self._row_to_ticket(row) if row else None

    def list_tickets(
        self,
        *,
        status: TicketStatus | None = None,
        assignee: str | None = None,
        waiting_for: str | None = None,
        parent_id: str | None = None,
    ) -> list[Ticket]:
        clauses: list[str] = []
        params: list[Any] = []
        if status is not None:
            clauses.append("status = ?")
            params.append(status.value)
        if assignee is not None:
            clauses.append("assignee = ?")
            params.append(assignee)
        if waiting_for is not None:
            clauses.append("waiting_for = ?")
            params.append(waiting_for)
        if parent_id is not None:
            clauses.append("parent_id = ?")
            params.append(parent_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"SELECT * FROM tickets {where} ORDER BY created_at DESC, id DESC"
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
            return [self._row_to_ticket(r) for r in rows]

    def list_inbox(self, participant_id: str) -> list[Ticket]:
        terminal = tuple(s.value for s in TERMINAL_STATUSES)
        placeholders = ", ".join("?" for _ in terminal)
        sql = f"""
            SELECT * FROM tickets
            WHERE status NOT IN ({placeholders})
              AND (
                    (waiting_for = ? AND status = ?)
                 OR (assignee = ? AND status != ?)
              )
            ORDER BY updated_at DESC, id DESC
        """
        params = [
            *terminal,
            participant_id,
            TicketStatus.WAITING_INPUT.value,
            participant_id,
            TicketStatus.WAITING_INPUT.value,
        ]
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
            return [self._row_to_ticket(r) for r in rows]

    def update_ticket(
        self,
        ticket: Ticket,
        *,
        expected_version: int,
        event: TicketEvent,
    ) -> Ticket:
        new_version = expected_version + 1
        updated_at = utc_now_iso()
        with self._lock:
            with self._conn:
                cur = self._conn.execute(
                    """
                    UPDATE tickets
                    SET parent_id = ?,
                        title = ?,
                        goal = ?,
                        context_json = ?,
                        assignee = ?,
                        waiting_for = ?,
                        pending_prompt = ?,
                        status = ?,
                        depth = ?,
                        hops = ?,
                        max_depth = ?,
                        max_hops = ?,
                        ttl_seconds = ?,
                        expires_at = ?,
                        escalation_target = ?,
                        wake_parent_on_done = ?,
                        version = ?,
                        result_summary = ?,
                        updated_at = ?
                    WHERE id = ? AND version = ?
                    """,
                    (
                        ticket.parent_id,
                        ticket.title,
                        ticket.goal,
                        json.dumps(ticket.context, ensure_ascii=False),
                        ticket.assignee,
                        ticket.waiting_for,
                        ticket.pending_prompt,
                        ticket.status.value,
                        ticket.depth,
                        ticket.hops,
                        ticket.max_depth,
                        ticket.max_hops,
                        ticket.ttl_seconds,
                        ticket.expires_at,
                        ticket.escalation_target,
                        1 if ticket.wake_parent_on_done else 0,
                        new_version,
                        ticket.result_summary,
                        updated_at,
                        ticket.id,
                        expected_version,
                    ),
                )
                if cur.rowcount == 0:
                    exists = self._conn.execute(
                        "SELECT version FROM tickets WHERE id = ?", (ticket.id,)
                    ).fetchone()
                    if exists is None:
                        raise NotFoundError(f"Ticket '{ticket.id}' not found")
                    raise ConcurrencyError(
                        f"Ticket '{ticket.id}' version conflict: expected {expected_version}, "
                        f"actual {exists['version']}"
                    )
                self._insert_event(event)
            row = self._conn.execute(
                "SELECT * FROM tickets WHERE id = ?", (ticket.id,)
            ).fetchone()
            return self._row_to_ticket(row)

    def append_event(
        self,
        ticket_id: str,
        actor_id: str,
        event_type: EventType,
        payload: dict[str, Any] | None = None,
    ) -> TicketEvent:
        with self._lock:
            with self._conn:
                exists = self._conn.execute(
                    "SELECT 1 FROM tickets WHERE id = ?", (ticket_id,)
                ).fetchone()
                if exists is None:
                    raise NotFoundError(f"Ticket '{ticket_id}' not found")
                event = TicketEvent(
                    id=f"evt_{uuid.uuid4().hex[:12]}",
                    ticket_id=ticket_id,
                    seq=0,
                    actor_id=actor_id,
                    event_type=event_type,
                    payload=dict(payload or {}),
                )
                return self._insert_event(event)

    def list_events(self, ticket_id: str) -> list[TicketEvent]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM ticket_events WHERE ticket_id = ? ORDER BY seq ASC",
                (ticket_id,),
            ).fetchall()
            return [self._row_to_event(r) for r in rows]

    def add_artifact(self, artifact: Artifact, event: TicketEvent) -> Artifact:
        with self._lock:
            with self._conn:
                exists = self._conn.execute(
                    "SELECT 1 FROM tickets WHERE id = ?", (artifact.ticket_id,)
                ).fetchone()
                if exists is None:
                    raise NotFoundError(f"Ticket '{artifact.ticket_id}' not found")
                self._conn.execute(
                    """
                    INSERT INTO artifacts (id, ticket_id, name, mime_type, content, created_by, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        artifact.id,
                        artifact.ticket_id,
                        artifact.name,
                        artifact.mime_type,
                        artifact.content,
                        artifact.created_by,
                        artifact.created_at,
                    ),
                )
                self._insert_event(event)
            return artifact

    def list_artifacts(self, ticket_id: str) -> list[Artifact]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM artifacts WHERE ticket_id = ? ORDER BY created_at ASC",
                (ticket_id,),
            ).fetchall()
            return [self._row_to_artifact(r) for r in rows]

    def list_expired_tickets(self, now_iso: str) -> list[Ticket]:
        terminal = tuple(s.value for s in TERMINAL_STATUSES)
        placeholders = ", ".join("?" for _ in terminal)
        sql = f"""
            SELECT * FROM tickets
            WHERE expires_at IS NOT NULL
              AND expires_at <= ?
              AND status NOT IN ({placeholders})
              AND status != ?
        """
        params = [now_iso, *terminal, TicketStatus.WAITING_INPUT.value]
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
            return [self._row_to_ticket(r) for r in rows]

    def close(self) -> None:
        with self._lock:
            self._conn.close()
