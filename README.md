# agent-ticket — Embedded ticket SDK for multi-agent and human–agent collaboration

English · [简体中文](README.zh-CN.md)

Track one business goal across agent handoffs, human decisions and revisions. A ticket records who owns the next step, which artifact is under review and who can accept it. A worker can stop after asking a question. With durable SQLite dispatch, another worker can resume after a restart.

The Python core uses only the standard library. Use in-memory storage for short workflows or a local SQLite file for independent processes on one host. No model account or background service is required.

## Try the workflow

From the repository root, run the demo with Python 3.10 or later. It uses the standard library and simulated agents, so you can try it without a model account.

```bash
python3 examples/01_human_agent_loop.py --web
```

Open the local URL printed in the terminal. In **Waiting for input**, select the gateway patch and approve it as Alice. The coder attaches the patch, the coordinator requests a review, and the parent ticket closes with a release summary. Omit `--web` to respond in the terminal.

## Register an agent

Register a synchronous function with `@hub.agent`. In this example the writer pauses until the editor supplies a title, then attaches a Markdown draft to the ticket.

```python
from agent_ticket import TicketContext, TicketHub

hub = TicketHub()
hub.register_human("editor", "Editor")

@hub.agent("writer", "Writer")
def write_notes(ctx: TicketContext) -> None:
    answer = ctx.last_input
    if answer is None:
        ctx.request_input("What title should the release notes use?", target_id="editor")
        return
    ctx.add_artifact("release-notes.md", f"# {answer['reply']}\n")
    ctx.resolve("Release notes drafted")

try:
    ticket = hub.create_ticket(
        "Draft release notes", "Create a draft with the requested title", created_by="editor", assignee="writer"
    )
    hub.wait_until_idle()
    waiting = hub.list_inbox("editor")[0]
    hub.provide_input(
        waiting.id, actor_id="editor", reply="December update", expected_version=waiting.version
    )
    hub.wait_until_idle()
    print(hub.list_artifacts(ticket.id)[0].content)  # Prints: # December update
finally:
    hub.close()
```

Each turn starts at the handler's entry point. Use replies, child tickets, and artifacts to decide what to do next. If the handler calls an external service, make repeated execution safe for that operation.

### When a turn ends

A `TicketContext` can write only while its handler owns the dispatched ticket version. Return after assigning, requesting input, submitting a review, resolving or failing. A saved context can still read the latest ticket after the handler returns. Further writes raise `ConcurrencyError`, even if the ticket has since returned to the same agent.

The built-in SQLite store checks ownership in the write transaction for comments, child creation and artifacts. Custom stores need the optional `supports_turn_checks` contract in [TicketStore](agent_ticket/store.py) for that guarantee. Older stores get a preflight check for these operations.

## Storage and dispatch

`TicketHub()` uses an in-memory SQLite database. Pass `db_path="tickets.db"` to persist tickets, events, and artifacts. To inspect an inbox from another process that shares the file, run:

```bash
python3 -m agent_ticket --db tickets.db inbox editor
```

By default dispatch runs inside the Hub process. An independent CLI reply updates the ticket but leaves scheduling to the application.

### Durable SQLite dispatch

Enable scheduling once with `TicketHub(db_path="tickets.db", durable=True)` or the CLI flag `--durable` before the subcommand. The setting persists in the file. Subsequent Hubs and CLI commands inherit it when the option is omitted. Explicitly disabling it on that file raises `SchemaError`. With an injected store, configure `SQLiteTicketStore(path, durable=True)` directly.

After a restart, register the handlers, then consume pending work. This example reuses the `write_notes` function above.

```python
from agent_ticket import TicketHub

worker = TicketHub(db_path="tickets.db", durable=True, auto_dispatch=False)
try:
    worker.register_agent("writer", "Writer", handler=write_notes)
    while worker.run_pending():
        pass
finally:
    worker.close()
```

Each `run_pending()` processes one snapshot synchronously and returns the number of turns started. `process_ticket(id)` consumes one pending turn for a specific ticket. Missing handlers leave work queued. Run another scan when an external producer submits work. Automatic dispatch optimizes local writes only. `wait_until_idle()` observes the local thread pool.

- Creation, claim, assignment, accepted replies, explicit review routing, change requests and eligible child completions commit work alongside their events. Only runnable agent tickets qualify. Submitting without a reviewer leaves routing to the caller.
- Inspect `hub.list_executions(ticket_id)` for the first triggering event and status. Repeated wakes merge while pending. At start, `ctx.execution.through_seq` freezes the input boundary. Successful turns record it as `processed_seq`. Later wakes queue a follow-up. Events and artifacts written through the context carry `ctx.execution_id`.
- A normal return acknowledges the turn. A parent can return after spawning children and remain idle. A handoff, input request or review submission ends the turn in the transition transaction. Return immediately. An ordinary uncaught handler exception fails the current execution and ticket. External cancellation or reassignment invalidates the old turn. A late exception cannot reverse a committed handoff.

**Upgrade and recovery limits.** Stop older writers and back up the SQLite file before opening it with this version. The first open migrates the unversioned 0.2 layout transactionally, even in local mode. Existing tickets receive no speculative work. To resume one explicitly, use `hub.resume_ticket(ticket.id, actor_id="editor", expected_version=ticket.version)`. Pending work survives producer exit. Reconcile pre-lease executions marked failed during migration before resuming them.

### Recovery, review and access control

Poll `run_pending()` periodically for offline writes, expired leases and delayed retries. A worker renews its 30-second lease automatically. Each new claim increments the generation and blocks writes from earlier attempts. Raise `RetryableError` for transient errors. The default budget is three attempts including the first. Inspect `hub.list_attempts(execution.id)` for outcomes. Call `close()` outside handlers to stop new claims and drain active work.

Use stable `key=` values on `ctx.spawn`, `ctx.comment` and `ctx.add_artifact` for replay across turns. For external effects, use `ctx.effect_key(name)` with a service that supports deduplication. A worker crash can repeat a callback. Reconcile uncertain remote results before trying again.

Pin an artifact with `ctx.submit_review(summary, reviewer_id=..., artifact_id=...)`. Changes return to the submitter by default. Questions asked during review resume in review. Use the displayed version to accept or return a reviewed artifact. Resolve records its exact ID. `ctx.wait_for_children(*ids)` returns terminal child snapshots or `None` while waiting. Return from the handler when waiting.

The host supplies a policy hook and authenticates participants. The standalone CLI and board are trusted local clients. See the [operating guide](docs/reliability.md) for policy scope, worker configuration, failure handling and upgrade steps, and the [SQLite measurements](benchmarks/README.md) for test conditions.

### Require approval for a review

Submit with `ctx.submit_review("Ready", reviewer_id="reviewer", artifact_id=patch.id, approver_id="owner")`. The reviewer asks the owner for input with `ctx.request_input("Accept this revision?", target_id="owner")`. Inspect `ctx.ticket.approval_granted` when the reviewer resumes. Return work with `ctx.request_changes(...)` on refusal. Only the current designated reviewer can accept or return a routed review. The owner’s approval authorizes acceptance. The reviewer still calls `resolve`.

**Behavior change.** An explicit `approved=False` blocks success even for older callers and outside review. A plain reply or reassignment cannot clear it. A fresh prompt to the same approver can reverse the decision. Each resubmission requires fresh approval once an approver is bound. See the [schema 5 upgrade and approval rules](docs/reliability.md#approval-and-acceptance).

### Command rules for the next release

- Once a ticket reaches `done`, `failed` or `cancelled`, further status changes raise `InvalidTransitionError`. A repeated completion leaves the version, summary and parent history intact.
- Only `assign` can keep the current status during a transition. It counts as a handoff in `in_progress`, `in_review` and `waiting_input`. During a wait it preserves the question and respondent. Refresh the version before replying. The new assignee resumes after the reply. An over-limit handoff during a wait raises `GuardrailError`.
- `provide_input` accepts a string reply and an optional boolean `approved`. Integers and strings such as `"false"` raise `TicketValidationError` (HTTP 400). Replaying the same actor, request version, reply and decision returns the current ticket without another event or dispatch, even after completion.
- New ticket, event and artifact IDs keep their prefixes and use all 32 UUIDv4 hex digits. Treat IDs as opaque strings. Existing short IDs still work.

### Limits and expiry

`max_depth`, `max_hops` and `ttl_seconds` accept non-negative integers. A child can inherit or tighten the parent's depth and handoff limits. Depth starts at zero on the root and each ticket has its own handoff counter.

Call `check_expired_tickets()` to escalate overdue work to a registered human. A TTL of zero makes the ticket eligible immediately. Scans skip waiting and terminal tickets. An accepted reply clears an elapsed `expires_at` and leaves a future deadline unchanged. The original `ttl_seconds` remains on the ticket.

The scan returns the escalated tickets. If some escalations fail, it finishes the batch and raises `EscalationError`. Inspect `.failures` for errors keyed by ticket ID and `.escalated` for committed successes. Missing or non-human targets and tickets in review require attention. The scan skips concurrent version conflicts and checks eligibility again on the next call.

### Atomic completion

With SQLite, `resolve`, `fail` and `cancel` commit the ticket outcome, its status event and any eligible parent notification in one transaction. A waiting parent receives the event and keeps its pending question. A closed parent or a child with `wake_parent_on_done=False` produces no parent notification. Local dispatch follows commit and still requires a running Hub.

For custom backends, use `TicketHub(store=store, require_atomic_completion=True)` to reject stores without the [AtomicCompletionStore](agent_ticket/store.py) extension at startup. By default older stores can still run with separate writes. To verify an implementation, combine [CompletionContract](tests/test_completion_contract.py) with `unittest.TestCase` and supply an empty store and a context manager that injects and checks a failed parent event write.

## Upgrading from 0.1 to 0.2

Submit the version displayed with the prompt as `expected_version` (CLI: `--expected-version`). When retrying, use the same actor, version, and reply. Replaying an accepted response records it only once. On a conflict, show the updated prompt before requesting a new decision. The SDK raises `ConcurrencyError`; HTTP clients receive 409. Existing SQLite databases remain compatible.

## License

[MIT](LICENSE)
