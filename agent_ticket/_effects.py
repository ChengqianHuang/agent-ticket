"""Ticket-scoped effect receipts. Look up and record only inside the mutation transaction."""

import hashlib
import json
import sqlite3

from .models import (
    Artifact,
    EventType,
    IdempotencyConflict,
    Ticket,
    TicketEvent,
    TicketStatus,
)


def fingerprint(operation: str, *fields: object) -> str:
    raw = json.dumps([operation, *fields], sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()


def replay(conn: sqlite3.Connection, ticket_id: str, key: str, digest: str):
    row = conn.execute(
        "SELECT fingerprint, result_json FROM effects WHERE ticket_id = ? AND effect_key = ?",
        (ticket_id, key),
    ).fetchone()
    if row is None:
        return None
    if row["fingerprint"] != digest:
        raise IdempotencyConflict(f"Effect key already used with different input on '{ticket_id}'")
    result = json.loads(row["result_json"])
    if "status" in result:
        result["status"] = TicketStatus(result["status"])
        return Ticket(**result)
    if "event_type" in result:
        result["event_type"] = EventType(result["event_type"])
        return TicketEvent(**result)
    return Artifact(**result)


def record(
    conn: sqlite3.Connection, ticket_id: str, key: str, digest: str, result: Ticket | TicketEvent | Artifact
) -> None:
    conn.execute(
        "INSERT INTO effects(ticket_id, effect_key, fingerprint, result_json) VALUES (?,?,?,?)",
        (ticket_id, key, digest, json.dumps(result.to_dict())),
    )
