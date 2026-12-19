"""Domain models, state machine transitions, and exceptions for agent-ticket."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any
from uuid import uuid4


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid4().hex}"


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
        {TicketStatus.IN_PROGRESS, TicketStatus.IN_REVIEW, TicketStatus.FAILED, TicketStatus.CANCELLED}
    ),
    TicketStatus.IN_REVIEW: frozenset(
        {
            TicketStatus.WAITING_INPUT,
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


class Action(str, Enum):
    CLAIM = "claim"
    ASSIGN = "assign"
    SUBMIT_REVIEW = "submit_review"
    REQUEST_CHANGES = "request_changes"
    REQUEST_INPUT = "request_input"
    PROVIDE_INPUT = "provide_input"
    RESOLVE = "resolve"
    CANCEL = "cancel"
    ESCALATE = "escalate"
    FAIL = "fail"
    RESUME = "resume"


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
    RESUME_REQUESTED = "resume_requested"


class ExecutionStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


@dataclass(frozen=True)
class Execution:
    """A persisted turn. through_seq freezes at start and processed_seq records acknowledgement."""

    id: str
    ticket_id: str
    assignee: str
    ticket_version: int
    trigger_event_id: str
    cause: EventType
    through_seq: int
    processed_seq: int | None
    status: ExecutionStatus
    created_at: str
    finished_at: str | None
    error: str | None
    generation: int = 0
    lease_until: float | None = None
    next_retry_at: float | None = None
    max_attempts: int | None = None


@dataclass(frozen=True)
class Attempt:
    execution_id: str
    generation: int
    worker_id: str
    started_at: float
    finished_at: float | None
    outcome: str | None
    error: str | None


class TicketError(Exception):
    """Base exception for all ticket SDK errors."""


class RetryableError(TicketError):
    """Request another attempt at a transient failure in a durable handler."""


class IdempotencyConflict(TicketError):
    """An effect key was reused for a different logical operation."""


class SchemaError(TicketError):
    """The SQLite database cannot be safely opened or written in the requested mode."""


class TicketValidationError(TicketError, ValueError):
    """Raised when a command argument has an invalid type or value."""


class NotFoundError(TicketError):
    """Raised when a ticket or participant cannot be found."""


class InvalidTransitionError(TicketError):
    """Raised when a ticket status transition violates the state machine."""


class GuardrailError(TicketError):
    """Raised when an operation violates a configured safety guardrail."""


class EscalationError(GuardrailError):
    """A deadline scan finished with one or more rejected escalations."""

    def __init__(self, failures: dict[str, TicketError], escalated: list[Ticket]) -> None:
        self.failures = failures
        self.escalated = escalated
        details = ", ".join(f"{key}: {error}" for key, error in failures.items())
        super().__init__(f"Failed to escalate {len(failures)} ticket(s): {details}")


class ConcurrencyError(TicketError):
    """Raised when an optimistic locking version check fails."""


class TicketPermissionError(TicketError):
    """Raised when an actor is not permitted to perform a ticket action."""


def require_current_turn(
    ticket_id: str,
    agent_id: str,
    expected_version: int,
    *,
    assignee: str | None,
    version: int,
    status: TicketStatus,
) -> None:
    """A turn ends on any ticket transition, even a transfer back to the same agent."""
    if (
        version != expected_version
        or assignee != agent_id
        or status not in (TicketStatus.IN_PROGRESS, TicketStatus.IN_REVIEW)
    ):
        raise ConcurrencyError(
            f"Stale turn for agent '{agent_id}' on ticket '{ticket_id}' "
            f"at version {expected_version} (current version {version})"
        )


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
    execution_id: str | None = None
    generation: int | None = None
    revision: int = 1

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
    execution_id: str | None = None
    generation: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "ticket_id": self.ticket_id,
            "seq": self.seq,
            "execution_id": self.execution_id,
            "generation": self.generation,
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
    submitter_id: str | None = None
    reviewer_id: str | None = None
    review_revision: int = 0
    review_artifact_id: str | None = None
    accepted_artifact_id: str | None = None
    review_suspended: bool = False
    approver_id: str | None = None
    approval_granted: bool | None = None

    def require_reviewer(self, actor_id: str) -> None:
        if (
            self.status == TicketStatus.IN_REVIEW
            and self.reviewer_id is not None
            and actor_id != self.reviewer_id
        ):
            raise TicketPermissionError(f"Review belongs to '{self.reviewer_id}'")

    def require_acceptance(self, actor_id: str) -> None:
        self.require_reviewer(actor_id)
        if self.approver_id is not None and self.approval_granted is not True:
            raise TicketPermissionError(f"Acceptance requires approval by '{self.approver_id}'")
        if self.status != TicketStatus.IN_REVIEW and (
            self.review_artifact_id or (self.approver_id is not None and self.review_revision)
        ):
            raise InvalidTransitionError("Resubmit the revised work before acceptance")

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
            "submitter_id": self.submitter_id,
            "reviewer_id": self.reviewer_id,
            "review_revision": self.review_revision,
            "review_artifact_id": self.review_artifact_id,
            "accepted_artifact_id": self.accepted_artifact_id,
            "review_suspended": self.review_suspended,
            "approver_id": self.approver_id,
            "approval_granted": self.approval_granted,
        }
