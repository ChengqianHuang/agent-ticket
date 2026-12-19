"""Storage protocol and default SQLite backend with optimistic locking."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

from . import _effects
from . import _executions as queue
from ._schema import durable_enabled, initialize
from .models import (
    TERMINAL_STATUSES,
    VALID_TRANSITIONS,
    Artifact,
    Attempt,
    ConcurrencyError,
    EventType,
    Execution,
    InvalidTransitionError,
    NotFoundError,
    Participant,
    ParticipantKind,
    SchemaError,
    Ticket,
    TicketEvent,
    TicketStatus,
    new_id,
    require_current_turn,
    utc_now_iso,
)


class TicketStore(Protocol):
    """Storage interface allowing pluggable persistence backends.

    Stores opting into supports_turn_checks accept a keyword-only turn_version
    on create_ticket, append_event and add_artifact. Check the source ticket
    (the parent for a spawn), its assignee and version in the write transaction.
    Reject stale writes with ConcurrencyError before committing any effects.
    """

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


@dataclass(frozen=True)
class CompletionResult:
    """Committed ticket snapshot and optional parent eligible for local dispatch."""

    ticket: Ticket
    parent_to_dispatch: str | None = None


@runtime_checkable
class AtomicCompletionStore(TicketStore, Protocol):
    """Optional extension for stores that commit a terminal outcome atomically."""

    def complete_ticket(
        self, ticket: Ticket, *, expected_version: int, event: TicketEvent
    ) -> CompletionResult:
        """Commit the outcome and status event under a version check.

        The supplied ticket provides the terminal status and result summary.
        Read all other fields from storage. Require a matching STATUS_CHANGED
        event and reject a stale expected_version with ConcurrencyError.
        Read the persisted child and parent within the same write transaction.
        If wake-up is enabled, append CHILD_COMPLETED to a nonterminal parent
        without changing its version. A waiting parent records the event but
        is excluded from dispatch. Return only after commit. Roll back all
        effects on any error, including a failed parent event insert.
        """
        ...


def child_completion_payload(child: Ticket) -> dict[str, Any]:
    return {
        "child_id": child.id,
        "child_title": child.title,
        "child_status": child.status.value,
        "result_summary": child.result_summary,
    }


class SQLiteTicketStore:
    """Zero-dependency SQLite ticket store with thread safety and optimistic locking."""

    supports_turn_checks = True

    def __init__(self, db_path: str | Path = ":memory:", *, durable: bool | None = None) -> None:
        self._db_path = str(db_path)
        if self._db_path != ":memory:":
            Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self._db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        try:
            self.durable = initialize(self._conn, durable)
            if self._db_path != ":memory:":
                self._conn.execute("PRAGMA journal_mode=WAL")
        except BaseException:
            self._conn.close()
            raise

    @contextmanager
    def _write(self) -> Iterator[None]:
        with self._lock, self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            if not self.durable and durable_enabled(self._conn):
                raise SchemaError("Durable scheduling was enabled. Reopen this store before writing")
            yield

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
            submitter_id=row["submitter_id"],
            reviewer_id=row["reviewer_id"],
            review_revision=row["review_revision"],
            review_artifact_id=row["review_artifact_id"],
            accepted_artifact_id=row["accepted_artifact_id"],
            review_suspended=bool(row["review_suspended"]),
            approver_id=row["approver_id"],
            approval_granted=None if row["approval_granted"] is None else bool(row["approval_granted"]),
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
            execution_id=row["execution_id"],
            generation=row["generation"],
        )

    @staticmethod
    def _row_to_artifact(row: sqlite3.Row) -> Artifact:
        return Artifact(
            id=row["id"],
            ticket_id=row["ticket_id"],
            name=row["name"],
            mime_type=row["mime_type"],
            content=row["content"],
            revision=row["revision"],
            created_by=row["created_by"],
            created_at=row["created_at"],
            execution_id=row["execution_id"],
            generation=row["generation"],
        )

    def _next_seq(self, ticket_id: str) -> int:
        row = self._conn.execute(
            "SELECT COALESCE(MAX(seq), 0) + 1 AS next_seq FROM ticket_events WHERE ticket_id = ?",
            (ticket_id,),
        ).fetchone()
        return int(row["next_seq"])

    def _insert_event(self, event: TicketEvent) -> TicketEvent:
        seq = self._next_seq(event.ticket_id)
        stored = replace(event, seq=seq, payload=dict(event.payload))
        self._conn.execute(
            """
            INSERT INTO ticket_events (id, ticket_id, seq, actor_id, event_type, payload_json, created_at,
                                       execution_id, generation, request_version)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                stored.id,
                stored.ticket_id,
                stored.seq,
                stored.actor_id,
                stored.event_type.value,
                json.dumps(stored.payload, ensure_ascii=False),
                stored.created_at,
                stored.execution_id,
                stored.generation,
                stored.payload.get("request_version")
                if stored.event_type == EventType.INPUT_PROVIDED
                else None,
            ),
        )
        return stored

    def save_participant(self, participant: Participant) -> Participant:
        with self._write():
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
            rows = self._conn.execute("SELECT * FROM participants ORDER BY kind, id").fetchall()
            return [self._row_to_participant(r) for r in rows]

    def _check_ticket_write(
        self,
        ticket_id: str,
        actor_id: str,
        version: int | None,
        execution_id: str | None,
        generation: int | None,
    ) -> None:
        """Check ownership under the transaction's write lock."""
        row = self._conn.execute(
            "SELECT assignee, version, status FROM tickets WHERE id = ?", (ticket_id,)
        ).fetchone()
        if row is None:
            raise NotFoundError(f"Ticket '{ticket_id}' not found")
        if execution_id is not None:
            queue.require_running(self._conn, execution_id, ticket_id, row["version"], generation)
        if version is not None:
            require_current_turn(
                ticket_id,
                actor_id,
                version,
                assignee=row["assignee"],
                version=row["version"],
                status=TicketStatus(row["status"]),
            )

    def create_ticket(
        self,
        ticket: Ticket,
        initial_event: TicketEvent,
        *,
        turn_version: int | None = None,
        effect_key: str | None = None,
    ) -> Ticket:
        with self._write():
            if turn_version is not None:
                if ticket.parent_id is None:
                    raise ValueError("A guarded spawn requires a parent ticket")
                self._check_ticket_write(
                    ticket.parent_id,
                    ticket.created_by,
                    turn_version,
                    initial_event.execution_id,
                    initial_event.generation,
                )
            if effect_key is not None:
                digest = _effects.fingerprint(
                    "spawn",
                    ticket.title,
                    ticket.goal,
                    ticket.created_by,
                    ticket.assignee,
                    ticket.context,
                    ticket.ttl_seconds,
                    ticket.wake_parent_on_done,
                )
                prior = _effects.replay(self._conn, ticket.parent_id, effect_key, digest)
                if prior is not None:
                    return prior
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
            stored = self._insert_event(initial_event)
            if self.durable:
                queue.enqueue(self._conn, ticket, stored)
            result = self._written_ticket(ticket.id)
            if effect_key is not None:
                _effects.record(self._conn, ticket.parent_id, effect_key, digest, result)
            return result

    def _written_ticket(self, ticket_id: str) -> Ticket:
        """Read this write's snapshot before commit lets another writer advance it."""
        row = self._conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
        return self._row_to_ticket(row)

    def get_ticket(self, ticket_id: str) -> Ticket | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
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
        with self._write():
            if ticket.status == TicketStatus.DONE:
                current = self.get_ticket(ticket.id)
                if current is not None and current.version == expected_version:
                    current.require_acceptance(event.actor_id)
            return self._update_ticket(ticket, expected_version, event)

    def complete_ticket(
        self, ticket: Ticket, *, expected_version: int, event: TicketEvent
    ) -> CompletionResult:
        if ticket.status not in TERMINAL_STATUSES:
            raise InvalidTransitionError("Completion requires a terminal status")
        if event.ticket_id != ticket.id or event.event_type != EventType.STATUS_CHANGED:
            raise ValueError("Completion requires a status event for the same ticket")

        with self._write():
            current = self.get_ticket(ticket.id)
            if current is None:
                raise NotFoundError(f"Ticket '{ticket.id}' not found")
            if current.version != expected_version:
                raise ConcurrencyError(f"Expected version {expected_version}, found {current.version}")
            if ticket.status not in VALID_TRANSITIONS[current.status]:
                raise InvalidTransitionError(
                    f"Cannot complete '{ticket.id}' from '{current.status.value}' as '{ticket.status.value}'"
                )
            if ticket.status == TicketStatus.DONE:
                current.require_acceptance(event.actor_id)
            field = "summary" if ticket.status == TicketStatus.DONE else "reason"
            if (
                event.payload.get("from") != current.status.value
                or event.payload.get("to") != ticket.status.value
                or event.payload.get(field) != ticket.result_summary
            ):
                raise ValueError("Status event does not match the ticket outcome")

            # A completion changes the outcome, never the parent link or wake-up policy.
            outcome = replace(
                current,
                status=ticket.status,
                result_summary=ticket.result_summary,
                review_suspended=False,
                accepted_artifact_id=current.review_artifact_id
                if ticket.status == TicketStatus.DONE
                else None,
                waiting_for=None,
                pending_prompt=None,
            )
            saved = self._update_ticket(outcome, expected_version, event)
            if not saved.wake_parent_on_done or saved.parent_id is None:
                return CompletionResult(saved)
            parent = self.get_ticket(saved.parent_id)
            if parent is None or parent.status in TERMINAL_STATUSES:
                return CompletionResult(saved)

            notification = TicketEvent(
                id=new_id("evt"),
                ticket_id=parent.id,
                seq=0,
                actor_id=saved.assignee or saved.created_by,
                event_type=EventType.CHILD_COMPLETED,
                payload=child_completion_payload(saved),
                execution_id=event.execution_id,
                generation=event.generation,
            )
            stored = self._insert_event(notification)
            if self.durable:
                queue.enqueue(self._conn, parent, stored)
            dispatch = None if parent.status == TicketStatus.WAITING_INPUT else parent.id
            return CompletionResult(saved, dispatch)

    def _update_ticket(
        self, ticket: Ticket, expected_version: int, event: TicketEvent, *, starting: bool = False
    ) -> Ticket:
        """Write inside the caller's transaction. Only the outer operation may commit."""
        if event.execution_id is not None and not starting:
            queue.require_running(
                self._conn, event.execution_id, ticket.id, expected_version, event.generation
            )
        if ticket.review_artifact_id is not None and (
            ticket.status == TicketStatus.DONE
            or (ticket.status == TicketStatus.IN_REVIEW and event.event_type == EventType.STATUS_CHANGED)
            or (event.event_type == EventType.INPUT_PROVIDED and event.payload.get("approved") is True)
        ):
            current = self._conn.execute(
                """SELECT 1 FROM artifacts a WHERE a.id = ? AND a.ticket_id = ?
                   AND NOT EXISTS (SELECT 1 FROM artifacts b WHERE b.ticket_id = a.ticket_id
                                   AND b.name = a.name AND b.revision > a.revision)""",
                (ticket.review_artifact_id, ticket.id),
            ).fetchone()
            if current is None:
                raise ConcurrencyError("Review artifact is missing or superseded")
        new_version = expected_version + 1
        updated_at = utc_now_iso()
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
                updated_at = ?,
                submitter_id = ?, reviewer_id = ?, review_revision = ?,
                review_artifact_id = ?, accepted_artifact_id = ?, review_suspended = ?,
                approver_id = ?, approval_granted = ?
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
                ticket.submitter_id,
                ticket.reviewer_id,
                ticket.review_revision,
                ticket.review_artifact_id,
                ticket.accepted_artifact_id,
                int(ticket.review_suspended),
                ticket.approver_id,
                ticket.approval_granted,
                ticket.id,
                expected_version,
            ),
        )
        if cur.rowcount == 0:
            exists = self._conn.execute("SELECT version FROM tickets WHERE id = ?", (ticket.id,)).fetchone()
            if exists is None:
                raise NotFoundError(f"Ticket '{ticket.id}' not found")
            raise ConcurrencyError(
                f"Ticket '{ticket.id}' version conflict: expected {expected_version}, "
                f"actual {exists['version']}"
            )
        stored = self._insert_event(event)
        saved = self._written_ticket(ticket.id)
        if self.durable and not starting:
            queue.transition(self._conn, saved, stored)
        return saved

    def append_event(
        self,
        ticket_id: str,
        actor_id: str,
        event_type: EventType,
        payload: dict[str, Any] | None = None,
        *,
        turn_version: int | None = None,
        execution_id: str | None = None,
        generation: int | None = None,
        effect_key: str | None = None,
    ) -> TicketEvent:
        with self._write():
            self._check_ticket_write(ticket_id, actor_id, turn_version, execution_id, generation)
            if effect_key is not None:
                digest = _effects.fingerprint(event_type.value, actor_id, payload)
                prior = _effects.replay(self._conn, ticket_id, effect_key, digest)
                if prior is not None:
                    return prior
            event = TicketEvent(
                id=new_id("evt"),
                ticket_id=ticket_id,
                seq=0,
                actor_id=actor_id,
                event_type=event_type,
                payload=dict(payload or {}),
                execution_id=execution_id,
                generation=generation,
            )
            stored = self._insert_event(event)
            if effect_key is not None:
                _effects.record(self._conn, ticket_id, effect_key, digest, stored)
            return stored

    def find_reply(self, ticket_id: str, request_version: int | None = None) -> TicketEvent | None:
        with self._lock:
            if request_version is None:
                row = self._conn.execute(
                    """SELECT * FROM ticket_events WHERE ticket_id = ? AND event_type = 'input_provided'
                       ORDER BY seq DESC LIMIT 1""",
                    (ticket_id,),
                ).fetchone()
            else:
                row = self._conn.execute(
                    """SELECT * FROM ticket_events WHERE ticket_id = ? AND request_version = ?
                       ORDER BY seq DESC LIMIT 1""",
                    (ticket_id, request_version),
                ).fetchone()
            return self._row_to_event(row) if row else None

    def list_events(
        self, ticket_id: str, *, after_seq: int = 0, limit: int | None = None
    ) -> list[TicketEvent]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM ticket_events WHERE ticket_id = ? AND seq > ? ORDER BY seq LIMIT ?",
                (ticket_id, after_seq, limit if limit is not None else -1),
            )
            return [self._row_to_event(r) for r in rows]

    def add_artifact(
        self,
        artifact: Artifact,
        event: TicketEvent,
        *,
        turn_version: int | None = None,
        effect_key: str | None = None,
    ) -> Artifact:
        with self._write():
            self._check_ticket_write(
                artifact.ticket_id,
                artifact.created_by,
                turn_version,
                artifact.execution_id,
                artifact.generation,
            )
            if effect_key is not None:
                digest = _effects.fingerprint(
                    "artifact", artifact.created_by, artifact.name, artifact.mime_type, artifact.content
                )
                prior = _effects.replay(self._conn, artifact.ticket_id, effect_key, digest)
                if prior is not None:
                    return prior
            revision = self._conn.execute(
                "SELECT COALESCE(MAX(revision), 0) + 1 FROM artifacts WHERE ticket_id = ? AND name = ?",
                (artifact.ticket_id, artifact.name),
            ).fetchone()[0]
            artifact = replace(artifact, revision=revision)
            event = replace(event, payload={**event.payload, "revision": revision})
            self._conn.execute(
                """
                INSERT INTO artifacts (id, ticket_id, name, mime_type, content, created_by, created_at, execution_id, generation, revision)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    artifact.id,
                    artifact.ticket_id,
                    artifact.name,
                    artifact.mime_type,
                    artifact.content,
                    artifact.created_by,
                    artifact.created_at,
                    artifact.execution_id,
                    artifact.generation,
                    artifact.revision,
                ),
            )
            self._insert_event(event)
            if effect_key is not None:
                _effects.record(self._conn, artifact.ticket_id, effect_key, digest, artifact)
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

    def list_executions(self, ticket_id: str | None = None) -> list[Execution]:
        with self._lock:
            return queue.history(self._conn, ticket_id)

    def pending_executions(self, ticket_id: str | None = None) -> list[Execution]:
        with self._lock:
            return queue.pending(self._conn, ticket_id)

    def resume_ticket(self, ticket_id: str, actor_id: str, expected_version: int) -> TicketEvent:
        with self._write():
            ticket = self.get_ticket(ticket_id)
            if ticket is None:
                raise NotFoundError(f"Ticket '{ticket_id}' not found")
            if ticket.version != expected_version:
                raise ConcurrencyError(f"Ticket '{ticket_id}' changed before resumption")
            if not self.durable or not queue.eligible(self._conn, ticket):
                raise InvalidTransitionError("Resumption requires a runnable durable agent ticket")
            event = self._insert_event(
                TicketEvent(
                    id=new_id("evt"),
                    ticket_id=ticket_id,
                    seq=0,
                    actor_id=actor_id,
                    event_type=EventType.RESUME_REQUESTED,
                )
            )
            queue.enqueue(self._conn, ticket, event)
            return event

    def start_execution(
        self, candidate: Execution, *, worker_id: str, lease_seconds: float, max_attempts: int
    ) -> tuple[Execution, Ticket] | None:
        """Freeze the input position and claim an open ticket before entering user code."""
        with self._write():
            ready = queue.pending(self._conn, candidate.ticket_id)
            if not ready or ready[0].id != candidate.id or ready[0].generation != candidate.generation:
                return None
            execution = ready[0]
            ticket = self._written_ticket(execution.ticket_id)
            if not queue.eligible(self._conn, ticket):
                return None
            if ticket.status == TicketStatus.OPEN:
                event = TicketEvent(
                    id=new_id("evt"),
                    ticket_id=ticket.id,
                    seq=0,
                    actor_id=execution.assignee,
                    event_type=EventType.STATUS_CHANGED,
                    execution_id=execution.id,
                    generation=1,
                    payload={"from": ticket.status.value, "to": TicketStatus.IN_PROGRESS.value},
                )
                ticket = self._update_ticket(
                    replace(ticket, status=TicketStatus.IN_PROGRESS), ticket.version, event, starting=True
                )
            # Replays must observe the original input boundary, even after later wakes.
            through_seq = execution.through_seq if execution.generation else self._next_seq(ticket.id) - 1
            claimed = queue.claim(
                self._conn, execution, ticket.version, through_seq, worker_id, lease_seconds, max_attempts
            )
            return (claimed, ticket) if claimed is not None else None

    def renew_execution(self, execution: Execution, lease_seconds: float) -> bool:
        with self._write():
            now = time.time()
            cursor = self._conn.execute(
                """UPDATE executions SET lease_until = ? WHERE id = ? AND generation = ?
                   AND status = 'running' AND lease_until > ?""",
                (now + lease_seconds, execution.id, execution.generation, now),
            )
            return cursor.rowcount == 1

    def retry_execution(self, execution: Execution, error: str, delay: float) -> bool:
        with self._write():
            return queue.retry(self._conn, execution, error, delay)

    def finish_execution(self, execution: Execution, error: str | None = None) -> None:
        with self._write():
            if queue.live(self._conn, execution):
                queue.finish(self._conn, execution.id, execution.generation, error)

    def list_attempts(self, execution_id: str) -> list[Attempt]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM attempts WHERE execution_id = ? ORDER BY generation", (execution_id,)
            )
            return [Attempt(**dict(row)) for row in rows]

    def close(self) -> None:
        with self._lock:
            self._conn.close()
