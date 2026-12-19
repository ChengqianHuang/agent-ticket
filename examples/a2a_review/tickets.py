"""Local author and reviewer turns using the embedded SDK."""
import json

from agent_ticket import ConcurrencyError, EventType, TicketHub, TicketPermissionError, TicketStatus
from agent_ticket.a2a import A2AReview, task_links

from .peer import ENDPOINT


class Workflow:
    def __init__(self, directory):
        self.hub = TicketHub(db_path=str(directory / "tickets.db"), durable=True, auto_dispatch=False)
        self.hub.register_human("owner", "Owner")
        self.hub.register_agent("author", "Author")
        self.hub.register_agent("reviewer", "Reviewer", self.review)
        self.bridge = A2AReview(ENDPOINT, reviewer_id="reviewer", approver_id="owner")
        existing = self.hub.list_tickets()
        self.id = existing[0].id if existing else self.hub.create_ticket(
            "Gateway", "Review limit", created_by="owner", assignee="author"
        ).id

    def close(self):
        self.hub.close()

    @staticmethod
    def review(ctx):
        decision = ctx.ticket.approval_granted
        if decision is None:
            ctx.request_input("Accept this revision?", target_id="owner")
        elif decision:
            ctx.resolve("Accepted")
        else:
            ctx.request_changes(ctx.last_input["reply"])

    def receive(self, task):
        def author(ctx):
            self.bridge.bind(ctx, task)
            self.bridge.apply(ctx, task)

        self.hub.register_agent("author", "Author", author)
        self.hub.run_pending()
        self.hub.run_pending()
        waiting, = self.hub.list_inbox("owner")
        return waiting.version

    def reply(self, version, text, decision=None):
        try:
            self.hub.provide_input(
                self.id, actor_id="owner", expected_version=version, reply=text, approved=decision
            )
        except ConcurrencyError:
            return False
        return True

    def resume(self):
        self.hub.run_pending()

    def blocked(self):
        current = self.hub.get_ticket(self.id)
        try:
            self.hub.resolve(self.id, actor_id="reviewer", summary="Bypass", expected_version=current.version)
        except TicketPermissionError:
            return True
        return False

    def instruction(self):
        replies = [e for e in self.hub.list_events(self.id) if e.event_type == EventType.INPUT_PROVIDED]
        return replies[-1].payload["reply"]

    def previous(self):
        link = task_links(self.hub.list_artifacts(self.id))[-1]
        return link.task_id, link.context_id

    def accepted(self):
        ticket = self.hub.get_ticket(self.id)
        if ticket.status != TicketStatus.DONE:
            raise RuntimeError("Ticket did not close")
        result, = [a for a in self.hub.list_artifacts(self.id) if a.id == ticket.accepted_artifact_id]
        return json.loads(result.content)["artifact_id"]
