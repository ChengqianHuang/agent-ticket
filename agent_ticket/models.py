"""Domain models, state machine transitions, and exceptions for agent-ticket."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any


def utc_now_iso() -> str:
    """Return an ISO-8601 UTC timestamp string."""
    return datetime.now(timezone.utc).isoformat()


class ParticipantKind(str, Enum):
    HUMAN = "human"
    AGENT = "agent"


class TicketStatus(str, Enum):
    OPEN = "open"
    IN_PROGRESS = "in_progress"
    WAITING_INPUT = "waiting_input"
    IN_REVIEW = "in_review"
    DONE = "done"
    FAILED = "failed"
    CANCELLED = "cancelled"


TERMINAL_STATUSES: frozenset[TicketStatus] = frozenset(
    {TicketStatus.DONE, TicketStatus.FAILED, TicketStatus.CANCELLED}
)

VALID_TRANSITIONS: dict[TicketStatus, frozenset[TicketStatus]] = {
    TicketStatus.OPEN: frozenset(
        {TicketStatus.IN_PROGRESS, TicketStatus.WAITING_INPUT, TicketStatus.CANCELLED}
    ),
    TicketStatus.IN_PROGRESS: frozenset(
        {
            TicketStatus.WAITING_INPUT,
            TicketStatus.IN_REVIEW,
            TicketStatus.DONE,
            TicketStatus.FAILED,
            TicketStatus.CANCELLED,
        }
    ),
    TicketStatus.WAITING_INPUT: frozenset(
        {TicketStatus.IN_PROGRESS, TicketStatus.FAILED, TicketStatus.CANCELLED}
    ),
    TicketStatus.IN_REVIEW: frozenset(
        {
            TicketStatus.IN_PROGRESS,
            TicketStatus.DONE,
            TicketStatus.FAILED,
            TicketStatus.CANCELLED,
        }
    ),
    TicketStatus.DONE: frozenset(),
    TicketStatus.FAILED: frozenset(),
    TicketStatus.CANCELLED: frozenset(),
}


class EventType(str, Enum):
    CREATED = "created"
    ASSIGNED = "assigned"
    STATUS_CHANGED = "status_changed"
    COMMENT = "comment"
    INPUT_REQUESTED = "input_requested"
    INPUT_PROVIDED = "input_provided"
    ARTIFACT_ADDED = "artifact_added"
    CHILD_COMPLETED = "child_completed"
    ESCALATED = "escalated"


class TicketError(Exception):
    """Base exception for all ticket SDK errors."""


class NotFoundError(TicketError):
    """Raised when a ticket or participant cannot be found."""


class InvalidTransitionError(TicketError):
    """Raised when a ticket status transition violates the state machine."""


class GuardrailError(TicketError):
    """Raised when an operation violates a configured safety guardrail."""


class ConcurrencyError(TicketError):
    """Raised when an optimistic locking version check fails."""


class TicketPermissionError(TicketError):
    """Raised when an actor is not permitted to perform a ticket action."""


@dataclass
class Participant:
    """A human or AI agent participating in ticket collaboration."""

    id: str
    name: str
    kind: ParticipantKind
    skills: list[str] = field(default_factory=list)
    created_at: str = field(default_factory=utc_now_iso)

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "kind": self.kind.value,
            "skills": list(self.skills),
            "created_at": self.created_at,
        }


@dataclass
class Artifact:
    """Structured deliverable attached to a ticket."""

    id: str
    ticket_id: str
    name: str
    mime_type: str
    content: str
    created_by: str
    created_at: str = field(default_factory=utc_now_iso)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class TicketEvent:
    """Immutable audit log and discussion entry on a ticket."""

    id: str
    ticket_id: str
    seq: int
    actor_id: str
    event_type: EventType
    payload: dict[str, Any] = field(default_factory=dict)
    created_at: str = field(default_factory=utc_now_iso)

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "ticket_id": self.ticket_id,
            "seq": self.seq,
            "actor_id": self.actor_id,
            "event_type": self.event_type.value,
            "payload": dict(self.payload),
            "created_at": self.created_at,
        }


@dataclass
class Ticket:
    """Core collaboration unit shared symmetrically by humans and agents."""

    id: str
    title: str
    goal: str
    created_by: str
    parent_id: str | None = None
    context: dict[str, Any] = field(default_factory=dict)
    assignee: str | None = None
    waiting_for: str | None = None
    pending_prompt: str | None = None
    status: TicketStatus = TicketStatus.OPEN
    depth: int = 0
    hops: int = 0
    max_depth: int = 3
    max_hops: int = 5
    ttl_seconds: int | None = None
    expires_at: str | None = None
    escalation_target: str | None = None
    wake_parent_on_done: bool = True
    version: int = 1
    result_summary: str | None = None
    created_at: str = field(default_factory=utc_now_iso)
    updated_at: str = field(default_factory=utc_now_iso)

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "parent_id": self.parent_id,
            "title": self.title,
            "goal": self.goal,
            "context": dict(self.context),
            "created_by": self.created_by,
            "assignee": self.assignee,
            "waiting_for": self.waiting_for,
            "pending_prompt": self.pending_prompt,
            "status": self.status.value,
            "depth": self.depth,
            "hops": self.hops,
            "max_depth": self.max_depth,
            "max_hops": self.max_hops,
            "ttl_seconds": self.ttl_seconds,
            "expires_at": self.expires_at,
            "escalation_target": self.escalation_target,
            "wake_parent_on_done": self.wake_parent_on_done,
            "version": self.version,
            "result_summary": self.result_summary,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }
