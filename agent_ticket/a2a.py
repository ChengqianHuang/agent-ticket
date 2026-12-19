"""Optional bridge for complete A2A 1.0 Task snapshots from a trusted client.

The host owns the connection, outbound messages and reconciliation after ambiguous
sends. Bind only responses to a known outbound request, never arbitrary callbacks.
"""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from typing import Iterable

from a2a.types import Task, TaskState

from .hub import TicketContext
from .models import Artifact, ConcurrencyError, EventType, Ticket, TicketStatus, TicketValidationError

_LINK = "a2a.task.json"
_RESULT = "a2a.result.json"


@dataclass(frozen=True)
class TaskLink:
    endpoint: str
    context_id: str
    task_id: str
    review_round: int


def task_links(artifacts: Iterable[Artifact]) -> list[TaskLink]:
    """Recover bindings from a ticket's reserved artifacts in submission order."""
    bindings = sorted((a for a in artifacts if a.name == _LINK), key=lambda a: a.revision)
    return [TaskLink(**json.loads(a.content)) for a in bindings]


def _text(parts) -> str:
    if not parts or any(not p.HasField("text") for p in parts):
        raise TicketValidationError("Expected text parts only")
    return "".join(p.text for p in parts)


@dataclass(frozen=True)
class A2AReview:
    """One endpoint and one task per review round, backed by SQLite keyed effects."""

    endpoint: str
    reviewer_id: str
    approver_id: str

    def _link(self, ctx: TicketContext, task: Task) -> TaskLink:
        ticket = ctx.ticket
        if ticket.status != TicketStatus.IN_PROGRESS:
            raise ConcurrencyError("Remote delivery requires an active author turn")
        if not self.endpoint.strip() or not task.id.strip() or not task.context_id.strip():
            raise TicketValidationError("Missing endpoint, task or context identity")
        return TaskLink(self.endpoint, task.context_id, task.id, ticket.review_revision + 1)

    def bind(self, ctx: TicketContext, task: Task) -> TaskLink:
        """Checkpoint an acknowledged outbound request before processing its result."""
        link = self._link(ctx, task)
        previous = task_links(ctx.artifacts)
        if previous:
            last = previous[-1]
            if last.endpoint != link.endpoint or last.context_id != link.context_id:
                raise ConcurrencyError("Unexpected A2A endpoint or context")
            if last != link and (
                last.review_round >= link.review_round or any(p.task_id == link.task_id for p in previous)
            ):
                raise ConcurrencyError("Task already bound or reused across review rounds")
        ctx.add_artifact(
            _LINK, json.dumps(asdict(link), sort_keys=True), mime_type="application/json",
            key=f"a2a:binding:{link.review_round}",
        )
        return link

    def apply(self, ctx: TicketContext, task: Task) -> Ticket | None:
        """Consume a bound snapshot. None leaves polling or error policy to the host."""
        link = self._link(ctx, task)
        links = task_links(ctx.artifacts)
        if not links or links[-1] != link:
            raise ConcurrencyError("Snapshot does not match the current A2A task")
        state = task.status.state
        if state == TaskState.TASK_STATE_INPUT_REQUIRED:
            message = task.status.message
            if not message.message_id:
                raise TicketValidationError("A remote question must have a message ID")
            source = {**asdict(link), "message_id": message.message_id}
            if any(
                e.event_type == EventType.INPUT_REQUESTED
                and e.payload.get("metadata", {}).get("a2a") == source
                for e in ctx.events
            ):
                return None
            return ctx.request_input(
                _text(message.parts), target_id=self.approver_id, metadata={"a2a": source}
            )
        if state != TaskState.TASK_STATE_COMPLETED:
            return None
        if len(task.artifacts) != 1 or not task.artifacts[0].artifact_id:
            raise TicketValidationError("Expected a single identified A2A artifact")
        output = task.artifacts[0]
        result = {
            **asdict(link), "artifact_id": output.artifact_id,
            "name": output.name, "text": _text(output.parts),
        }
        artifact = ctx.add_artifact(
            _RESULT, json.dumps(result, sort_keys=True, ensure_ascii=False),
            mime_type="application/json", key=f"a2a:result:{link.review_round}",
        )
        return ctx.submit_review(
            "Remote result ready", reviewer_id=self.reviewer_id,
            approver_id=self.approver_id, artifact_id=artifact.id,
        )
