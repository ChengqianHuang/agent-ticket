"""SQLite execution queue primitives. The caller owns the write transaction."""

from __future__ import annotations

import sqlite3
import time

from .models import (
    TERMINAL_STATUSES,
    ConcurrencyError,
    EventType,
    Execution,
    ExecutionStatus,
    ParticipantKind,
    Ticket,
    TicketEvent,
    TicketStatus,
    new_id,
    utc_now_iso,
)


def history(conn: sqlite3.Connection, ticket_id: str | None = None) -> list[Execution]:
    query = """SELECT e.*, t.event_type AS cause FROM executions e
               JOIN ticket_events t ON t.id = e.trigger_event_id"""
    if ticket_id is not None:
        query += " WHERE e.ticket_id = ?"
    rows = conn.execute(query + " ORDER BY e.rowid", () if ticket_id is None else (ticket_id,))
    return [_execution(row) for row in rows]


def _execution(row: sqlite3.Row) -> Execution:
    fields = dict(row)
    fields["status"] = ExecutionStatus(fields["status"])
    fields["cause"] = EventType(fields["cause"])
    return Execution(**fields)


def eligible(conn: sqlite3.Connection, ticket: Ticket) -> bool:
    if ticket.status in TERMINAL_STATUSES or ticket.status == TicketStatus.WAITING_INPUT:
        return False
    return (
        conn.execute(
            "SELECT 1 FROM participants WHERE id = ? AND kind = ?",
            (ticket.assignee, ParticipantKind.AGENT.value),
        ).fetchone()
        is not None
    )


def enqueue(conn: sqlite3.Connection, ticket: Ticket, event: TicketEvent) -> None:
    if not eligible(conn, ticket):
        return
    # Keep the first cause stable. Only a pending turn may absorb a newer wake.
    conn.execute(
        """INSERT INTO executions
           (id, ticket_id, assignee, ticket_version, trigger_event_id, through_seq, status, created_at)
           VALUES (?, ?, ?, ?, ?, ?, 'pending', ?)
           ON CONFLICT(ticket_id) WHERE status = 'pending'
           DO UPDATE SET through_seq = MAX(through_seq, excluded.through_seq)""",
        (new_id("exe"), ticket.id, ticket.assignee, ticket.version, event.id, event.seq, utc_now_iso()),
    )


def end_attempt(
    conn: sqlite3.Connection, execution_id: str, generation: int, outcome: str, error: str | None = None
) -> None:
    conn.execute(
        """UPDATE attempts SET finished_at = ?, outcome = ?, error = ?
           WHERE execution_id = ? AND generation = ? AND finished_at IS NULL""",
        (time.time(), outcome, error, execution_id, generation),
    )


def finish(conn: sqlite3.Connection, execution_id: str, generation: int, error: str | None = None) -> None:
    status = ExecutionStatus.SUCCEEDED if error is None else ExecutionStatus.FAILED
    end_attempt(conn, execution_id, generation, status.value, error)
    conn.execute(
        """UPDATE executions SET status = ?, finished_at = ?, error = COALESCE(?,error),
                  lease_until = NULL, next_retry_at = NULL,
                  processed_seq = CASE WHEN ? IS NULL THEN through_seq END
           WHERE id = ? AND generation = ? AND status = 'running'""",
        (status.value, utc_now_iso(), error, error, execution_id, generation),
    )


def claim(
    conn: sqlite3.Connection,
    execution: Execution,
    version: int,
    through_seq: int,
    worker_id: str,
    lease_seconds: float,
    max_attempts: int,
) -> Execution | None:
    """Called with a freshly selected candidate under BEGIN IMMEDIATE."""
    now = time.time()
    generation = execution.generation + 1
    limit = execution.max_attempts or max_attempts
    error = execution.error
    if execution.lease_until is not None:
        error = "Worker lease expired"
        end_attempt(conn, execution.id, execution.generation, "expired", error)
    if generation > limit:
        finish(conn, execution.id, execution.generation, error or "Attempt limit reached")
        return None
    conn.execute(
        """UPDATE executions SET status = 'running', ticket_version = ?, through_seq = ?,
           generation = ?, lease_until = ?, max_attempts = ?, next_retry_at = NULL, error = ?
           WHERE id = ?""",
        (version, through_seq, generation, now + lease_seconds, limit, error, execution.id),
    )
    conn.execute(
        "INSERT INTO attempts(execution_id, generation, worker_id, started_at) VALUES (?,?,?,?)",
        (execution.id, generation, worker_id, now),
    )
    row = conn.execute(
        "SELECT *, ? AS cause FROM executions WHERE id = ?", (execution.cause.value, execution.id)
    ).fetchone()
    return _execution(row)


def live(conn: sqlite3.Connection, execution: Execution) -> bool:
    return (
        conn.execute(
            """SELECT 1 FROM executions WHERE id = ? AND generation = ?
           AND status = 'running' AND lease_until > ?""",
            (execution.id, execution.generation, time.time()),
        ).fetchone()
        is not None
    )


def retry(conn: sqlite3.Connection, execution: Execution, error: str, delay: float) -> bool:
    if not live(conn, execution):
        return True  # The successor owns the outcome.
    if execution.generation >= execution.max_attempts:
        return False
    end_attempt(conn, execution.id, execution.generation, "retry", error)
    # Retain the running slot during backoff. A later wake has its own pending slot.
    conn.execute(
        """UPDATE executions SET lease_until = NULL, next_retry_at = ?, error = ?
           WHERE id = ? AND generation = ?""",
        (time.time() + delay, error, execution.id, execution.generation),
    )
    return True


def transition(conn: sqlite3.Connection, ticket: Ticket, event: TicketEvent) -> None:
    """End the prior version's turns and publish its successor in the same commit."""
    if event.execution_id is not None:
        error = ticket.result_summary if ticket.status == TicketStatus.FAILED else None
        finish(conn, event.execution_id, event.generation, error)
    conn.execute(
        """UPDATE attempts SET finished_at = ?, outcome = 'cancelled'
           WHERE execution_id IN (SELECT id FROM executions WHERE ticket_id = ? AND status = 'running')
             AND finished_at IS NULL""",
        (time.time(), ticket.id),
    )
    conn.execute(
        """UPDATE executions SET status = 'cancelled', finished_at = ?, lease_until = NULL, next_retry_at = NULL
           WHERE ticket_id = ? AND status IN ('pending', 'running')""",
        (utc_now_iso(), ticket.id),
    )
    # A review submission without a named reviewer waits for explicit routing.
    if ticket.status == TicketStatus.IN_REVIEW and event.payload.get("reviewer_requested") is False:
        return
    enqueue(conn, ticket, event)


def require_running(
    conn: sqlite3.Connection, execution_id: str, ticket_id: str, version: int, generation: int | None
) -> None:
    row = conn.execute(
        """SELECT 1 FROM executions
           WHERE id = ? AND ticket_id = ? AND ticket_version = ? AND status = 'running'
           AND generation = ? AND lease_until > ?""",
        (execution_id, ticket_id, version, generation, time.time()),
    ).fetchone()
    if row is None:
        raise ConcurrencyError(f"Execution '{execution_id}' no longer owns '{ticket_id}'")


def pending(conn: sqlite3.Connection, ticket_id: str | None = None) -> list[Execution]:
    # A second wake during a handler stays pending until the active turn ends.
    sql = """SELECT e.*, c.event_type AS cause FROM executions e
             JOIN ticket_events c ON c.id = e.trigger_event_id
             JOIN tickets t ON t.id = e.ticket_id AND t.version = e.ticket_version
                 AND t.assignee = e.assignee
             JOIN participants p ON p.id = e.assignee AND p.kind = ?
             WHERE ((e.status = 'pending' AND NOT EXISTS (
                 SELECT 1 FROM executions a WHERE a.ticket_id = e.ticket_id AND a.status = 'running'
             )) OR (e.status = 'running' AND (e.lease_until <= ? OR e.next_retry_at <= ?)))"""
    now = time.time()
    params = [ParticipantKind.AGENT.value, now, now]
    if ticket_id is not None:
        sql += " AND e.ticket_id = ?"
        params.append(ticket_id)
    return [_execution(row) for row in conn.execute(sql + " ORDER BY e.rowid", params)]
