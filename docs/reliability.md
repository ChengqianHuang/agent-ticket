# Operating a durable worker

## Deployment and upgrade

Use a local SQLite file on a single host. Every writer must run the same SDK version. Separate worker processes can share the file and register different handlers. The SDK does not support shared network filesystems, distributed leases across hosts, untrusted clients or asynchronous handlers. Keep the system clock synchronized. A forward clock jump can expire claims early. A backward jump can postpone recovery.

Stop all old clients, checkpoint or back up the database with SQLite's backup API, and open a copy with the new SDK first. Check the ticket history and waiting inboxes before switching writers. Opening the database upgrades its schema transactionally, including when using local dispatch. Unknown future schema versions raise `SchemaError`. Roll back by restoring the backup with the old SDK. The project does not supply a downgrade migration.

- Enable durable dispatch once with `TicketHub(db_path=path, durable=True)`. The CLI can opt in with `--durable` before its subcommand. Older clients cannot enforce the setting.
- Migration leaves historical open tickets idle. A pre-lease execution found running at upgrade is marked failed for reconciliation. Check downstream results before calling `hub.resume_ticket(ticket.id, actor_id=owner, expected_version=ticket.version)`.
- Register handlers before scanning. A producer can commit while every worker is offline. With `auto_dispatch=False`, the application controls consumption. A single `run_pending()` scans currently eligible work once. An empty scan can mean a retry is scheduled for later or no handler is registered. Poll periodically even with local automatic dispatch enabled.

```python
def serve(worker, stop):
    try:
        while not stop.is_set():
            if worker.run_pending() == 0:
                stop.wait(0.5)
    finally:
        worker.close()
```

Use a `threading.Event` for `stop`. Call `close()` outside a handler. Shutdown stops fresh claims and drains active callbacks. Pending and delayed work remains in SQLite. A blocked callback can delay shutdown. Set deadlines on downstream operations.

## Delivery and failure handling

The delivery contract is **at least once**, with a finite attempt budget. A scan acquires a claim in a short write transaction. A worker renews its lease every third of `lease_seconds` (default 30 seconds). No transaction spans user code. A later scan can take an expired claim with the same execution ID and a higher generation. Expired generations cannot acknowledge the turn or mutate the ticket through `TicketContext`, even if the ticket version has not changed. Use context methods for worker writes. Direct Hub calls are independent commands from the host.

- `max_attempts` defaults to 3, including the initial attempt. The first claim fixes the budget for that execution. An expired final attempt fails the execution on the next scan and leaves ticket disposition to the operator.
- Raise `RetryableError` for a transient failure. A retry keeps the running slot reserved until `next_retry_at`, with a default `retry_delay` of one second. Subsequent wakes queue separately. On the last attempt a transient failure follows normal exception handling. A regular unhandled exception normally fails the current ticket immediately. A denied or stale operation cannot implicitly fail the ticket.
- A committed transition closes the turn. Late writes, late returns and late exceptions cannot undo it. In particular a request for input can succeed while the ticket stays open. Cancellation invalidates pending and running claims. It cannot interrupt a Python callback or reverse an external effect.
- Inspect `hub.list_executions(ticket_id)` and `hub.list_attempts(execution.id)`. The execution records its generation (attempt count), most recent error, lease deadline and next retry time. Deadlines use Unix seconds. Attempt records identify the worker, generation, start, finish and outcome. A successful retry retains the previous error for diagnosis.
- Read event pages with `hub.list_events(ticket_id, after_seq=last_seen, limit=100)`. Advance to the last returned sequence. Execution input ends at `ctx.execution.through_seq`. Reads of the current ticket and full event history remain live. Filter events by this boundary if the handler processes an exact batch.

## Idempotent effects

Use explicit, stable keys for logical writes. Each key is scoped to one ticket and shared across handlers and turns. Include a revision or business identifier when a new effect is intentional.

```python
def coordinator(ctx):
    part = ctx.spawn("Prepare", "Prepare the draft", assignee="author", key="draft-1")
    children = ctx.wait_for_children(part.id)
    if children is None:
        return
    if children[0].status != TicketStatus.DONE:
        ctx.fail("Draft unavailable")
        return
    ctx.add_artifact("report.md", "Draft ready", key="report-1")
    ctx.resolve("Complete")
```

Import `TicketStatus` from `agent_ticket`. SQLite records the effect receipt in the same transaction as the child, comment or artifact. Identical key and payload return the original snapshot. Use fresh child reads for current status. Different inputs raise `IdempotencyConflict`. Omitted keys in durable mode use the execution ID and position among unkeyed writes. This fallback requires deterministic write order on retry. Prefer named keys whenever branching or external calls can change that order. Unkeyed local-mode writes have no replay guarantee.

For an external service, send `ctx.effect_key("purchase-123")` as its idempotency key. The SDK cannot atomically commit a remote purchase and a SQLite record. After an ambiguous timeout, query the service by that key or reconcile against its business ledger before retrying. If it cannot deduplicate or expose the result, request human input and avoid automatic repetition.

## Reviews and policy

`ctx.submit_review(summary, reviewer_id=..., artifact_id=...)` pins an immutable artifact ID and increments the ticket's review round. Artifacts of the same name on a ticket have increasing revisions. Omitting the artifact selects the most recently added one, if any. A submission without an explicit reviewer waits for routing. `ctx.request_changes(feedback)` returns work to the submitter by default. Supply an assignee to override it. After changes, resubmit before accepting an artifact. A review question resumes in review on reply. The reply records input. Final acceptance uses `resolve` and records `accepted_artifact_id`. Artifact-backed decisions by the host require the displayed ticket version. Superseded artifact approvals fail even if only the artifact history changed.

`ctx.wait_for_children(*ids)` reads the selected direct children, or all children when no IDs are given. It returns `None` while any selected child is still active. Return from the handler then. Each active child must have completion notifications enabled. The next turn can inspect all terminal snapshots and decide how to handle partial failure. Failure and cancellation do not cascade in either direction. A closed parent gets no new child notification.

Pass `policy(action, actor_id, ticket_snapshot, target_id)` to `TicketHub` or inject it into `agent_ticket.cli.main(argv, policy=...)`. Only an explicit `True` allows a checked operation. The host authenticates actor IDs. The policy covers claims, reassignment, review, changes, questions and replies, resolution, failure, cancellation, escalation and resumption. It is a process-local command hook. It does not secure database access, participant registration, reads, comments, artifact writes or ticket creation. Configure every host separately. The standalone CLI and local board trust caller-supplied IDs. Keep them on a trusted machine. HTTP maps policy denials to 403, version conflicts to 409 and other ticket errors to 400.

## Approval and acceptance

Schema 5 adds `approver_id` and `approval_granted`. Upgrade with all old writers stopped. The migration scans input replies on active tickets. It restores the last refusal unless that respondent later approved. It leaves closed tickets intact. Review ambiguous legacy histories with multiple decision makers before resuming. Custom stores must round-trip both fields and validate acceptance against current state in the same transaction as completion.

- Pass a registered `approver_id` to `submit_review` to require approval before the first decision. Without it, a boolean decision during review binds its respondent. Explicit refusal also binds the respondent outside review. Use `approved=None` for information with no decision.
- Once bound, the approver persists across reassignment and revisions. Only that participant can provide a boolean decision. Other participants can still answer informational questions. A new prompt to the approver allows reconsideration. The host authenticates participants and controls who can reassign work through its policy.
- `approval_granted` is pending or unset (`None`), refused (`False`) or approved (`True`). Use this field for control flow. The most recent reply may belong to an earlier round. Replaying it does not grant approval again. A return for changes clears the decision. Submitting a new round retains the approver and resets the decision.
- A designated reviewer owns both acceptance and change requests. Explicit reassignment transfers that responsibility. Supply the displayed ticket version for reviews with an artifact or approver. A missing approval or wrong reviewer raises `TicketPermissionError`. The ticket stays open and no completion notification is written. The owner may still cancel, or a permitted worker may report failure. If a handler exits on a denied operation, inspect the execution and explicitly resume or redirect the ticket.
