# Engineering roadmap

Build an embeddable Python SDK that lets people and agents hand off work, wait for decisions, and finish a ticket across multiple executions. The first durability target is a single host with a local SQLite file and independent processes. Keep the synchronous API, standard-library core, and in-memory mode useful on their own.

The baseline is commit `050e42f` (0.2.0). Checkboxes track implementation and verification. The checks below describe the development build. Release status is tracked in stage 5.

## What must survive a failure

Consider a patch reviewed twice. The first reviewer returns it for changes. The author submits a second revision. An operator approves it from the CLI while the worker is offline. On restart, the worker must find the approval, resume the right revision, and notify the parent. A late result from the first review must have no effect on the second. A caller must be able to explain who acted, which revision they saw, and what remains outstanding.

Use this workflow as an integration test, with explicit crash points. Keep the identifiers separate.

| Record | Meaning | Lifetime |
| --- | --- | --- |
| Ticket | Business goal, responsibility, waiting party and acceptance | Spans handoffs and revisions |
| Execution | One requested turn for a specific assignee and cause | A reply, reassignment, or new review can schedule another turn |
| Attempt | One worker's claim on an execution | A retry acquires a new claim with a higher generation |
| Event | Ordered fact about a ticket | Append once per committed effect, retain through retries |
| Artifact revision | A particular deliverable produced by an execution | Review and acceptance identify the revision explicitly |

An execution can succeed by requesting input while the ticket remains open. An attempt can fail while the execution still has retries left. A remote task can span several local turns. Keep those outcomes distinct.

## Review of 0.2.0

Keep the explicit state graph, separate `assignee` and `waiting_for`, versioned replies, SQLite compare-and-swap updates, and atomic writes of a ticket and its own event. Keep local scheduling as an optimization. The following observations determine the order of work.

| Priority | Evidence at the baseline | Consequence | Work |
| --- | --- | --- | --- |
| P0 | Four independent SQLite connections attempted 400 comments. One run accepted 395 and raised five sequence conflicts. A controlled interleaving returned a claimed v2 snapshot to the creator of v1. | Standalone event allocation and write results crossed transaction boundaries. | 0 |
| P0 | Calling `resolve` twice on one child changed its summary and produced two `CHILD_COMPLETED` events. Injecting a failure at the parent append left a completed child with no notification. | A parent can observe either duplicate completion or no completion. | 1 |
| P0 | A handler that assigned to B and then raised marked B's ticket failed. A pre-handoff context could also resolve B's work. | A stale turn can overwrite a newer owner's decision. | 1, 2 |
| P0 | `_maybe_dispatch` uses an in-memory queue. The reopen test uses two consecutive Hubs in one process. | A committed CLI reply can have no runnable consumer after restart. | 2, 3 |
| P1 | `request_changes` defaults to the current reviewer. Most commands check registration alone. The board accepts caller-selected actor IDs. | Review routing and authority depend on application conventions. | 1, 4 |
| P1 | The store creates missing tables without a schema version. Tickets use eight UUID hex digits. History reads and reply replay scan all events. | Upgrades, ID collisions and long histories need explicit handling. | 1, 5 |

The first three rows were reproduced locally. The remaining rows come from source inspection. The comment count is a reproduction, not a performance benchmark.

## Implementation order

### 0. Establish the storage baseline

- [x] Serialize standalone event allocation before reading the next sequence. Read the created or updated ticket inside the write transaction. Cover both with independent SQLite clients.
- [x] Rename the database reopen test to describe what it verifies. Keep the HTTP integration test separate from the new storage tests.

**Exit check** — Four writers persist all 400 distinct comments with contiguous per-ticket sequences. A competing commit cannot change the snapshot returned by an earlier command. Run `python3 -m unittest discover -s tests -v`.

### 1. Protect existing commands before adding workers

Deliver these as small, ordered changes.

- [x] **1A — Stale turns.** Bind state-changing context calls to the version and assignee captured at dispatch. Reading a fresh snapshot must not renew authority. After handoff, suspension or cancellation, a late return or exception cannot change the new state. Use a barrier to race an active handler with a transfer, including A → B → A. Check the event log and inbox as well as the final status.
  - [Turn lifetime tests](tests/test_turn_lifetime.py) cover all eight context writes, late exceptions, resumption, and interleaving via a second SQLite connection. Handler return ends write access. Non-transition writes are checked inside the SQLite transaction. A custom store must implement the optional `supports_turn_checks` contract for the same atomicity. Stage 3 adds generation checks for durable attempts on the same version.
- [x] **1B — Store contract.** Define an atomic operation for a terminal transition, its event and a conditional parent notification. Check parent eligibility in the transaction. Implement it in SQLite and publish contract tests for other stores. Keep the old store protocol usable for its documented local capabilities. Require explicit capability support for stronger guarantees.
  - [Completion contract tests](tests/test_completion_contract.py) exercise the optional `AtomicCompletionStore` through all three Hub commands and directly. SQLite commits eligible parent notifications before local dispatch. Use `require_atomic_completion=True` when selecting a custom backend. The legacy path still performs separate writes.
- [x] **1C — Terminal invariants.** Enforce terminal rules uniformly in the Hub, including legacy stores. Reject repeated terminal commands without updating the version or summary. Preserve the existing replay contract for identical input replies. Specify which same-state commands are valid, including assignment during a wait. Test concurrent terminal commands, a waiting or closed parent, and disabled parent wake-up.
  - [Command tests](tests/test_ticket_boundaries.py) cover read-only replay after completion and reassignment without replacing a pending question. The Hub rejects repeated outcomes before writing to either store path. [Completion tests](tests/test_completion_contract.py) cover competing outcomes, conditional parent notification and legacy stores.
- [x] **1D — Boundary checks.** Validate approval types, prevent a child from raising inherited limits, define behavior for an expired deadline after a reply, and surface escalation failures. Generate full-length UUIDs for new records while treating existing IDs as opaque strings. Document behavior changes before release.
  - [Command rules](README.md#command-rules-for-the-next-release) describe the changes. [Boundary tests](tests/test_ticket_boundaries.py) cover strict decisions, inherited limits, one-shot deadlines, partial escalation failures and reopening short IDs. Stage 4 adds input suspension during review.

**Exit check** — Faults between the child and parent writes roll back both. Retrying commits one child outcome and at most one eligible parent notification. No stale turn can end another participant's work. At this stage a committed notification is a fact in the database. Restartable dispatch comes in stages 2–3.

### 2. Persist executions and the reason to run

- [x] Add a transactional schema upgrade path first. Test an actual 0.2 database with old IDs, a pending reply, comments and artifacts. Reopening must be safe. Roll back a failed migration and reject a newer unknown schema before writing. Do not infer runnable work from every old `IN_PROGRESS` row. Provide explicit resumption for ambiguous legacy tickets.
- [x] In durable mode, commit an eligible execution alongside the ticket change and event. Cover creation, assignment, replies, review, change requests and child completion. Use the execution row itself as the queue. Keep enqueueing independent of live handler registration. Preserve explicit manual processing and document how CLI producers join durable mode.
- [x] Give each trigger a stable identity. Coalesce repeated wakes without dropping new events arriving during an active turn. Persist the processed event position. Never schedule a waiting or terminal ticket for normal execution.
- [x] Define the handler contract for return, yield, exception and cancellation. Attach execution IDs to produced artifacts and events. Preserve `@hub.agent` and synchronous `TicketContext` entry points.

**Exit check** — Kill the producer immediately after commit and before any local notification. Reopen the file in a separate process and find exactly the committed work. A rolled-back command leaves no execution. A handler waiting on children stays idle until a new cause arrives.

[Migration tests](tests/test_schema_upgrade.py) use a [0.2.0 dump](tests/fixtures/legacy_0_2.sql) generated from commit `050e42f`. [Dispatch tests](tests/test_durable_dispatch.py) force producer exit before local notification, restart two successive consumers, inject failed queue writes and race child completions with a running parent. [Durable SQLite dispatch](README.md#durable-sqlite-dispatch) documents opt-in, scanning, explicit resume and the handler contract. Stage 3 handles lost workers with renewable leases.

### 3. Recover work safely across processes

- [x] Implement atomic claim, lease renewal, expiry and bounded retry. Use a generation per claim. Check the live generation in the same transaction as each worker mutation, including child creation and artifact writes. No database transaction may span a handler or network call.
- [x] Treat dispatch as at least once. Give retryable SDK operations a stable key scoped to their logical effect. Reuse the stored result for the same key and payload, reject conflicting reuse. Expose a stable key for external services. Document reconciliation for ambiguous outcomes when a downstream service cannot deduplicate.
- [x] Make shutdown stop new claims, drain or release outstanding work, and retain pending wakes. Expose execution history, attempt count, last error and next retry time without requiring a telemetry backend.

**Exit check** — Run a real CLI and two worker processes against one file. Kill the claimant, expire its lease, and resume with the second worker. Reject late writes from the first. Test a crash after writing an artifact, duplicate child notifications and cancellation during retry. Assert one logical SDK effect per key. External side effects require downstream cooperation.

[Recovery tests](tests/test_recovery.py) terminate a worker after its writes and recover with another process. Separate tests exercise a still-live stale worker, renewal, attempt exhaustion, pending wakes, effect conflicts and cancellation. The [worker contract](docs/reliability.md) covers external reconciliation and the need for periodic scans.

### 4. Make handoffs and acceptance explicit

- [x] Record submitter, reviewer and artifact revision. Return changes to the submitter by default and preserve explicit reassignment. Reject approval of a superseded revision. Define how input requested during review returns to review.
- [x] Provide a policy hook for claim, handoff, review, cancellation and escalation. The host authenticates identities. The built-in board remains a trusted local client. Cover denied actions across SDK, CLI and HTTP.
- [x] Support a keyed child operation and a small wait-for-children primitive. Specify failure and cancellation propagation. Verify parallel completions, repeated wakes and partial failure without relying on ticket titles.

**Exit check** — Run the two-revision scenario at the top of this document. Verify participant inboxes, accepted artifact, all attempts and ordered events after a restart.

[Review and policy tests](tests/test_review_policy.py) exercise two immutable artifact revisions, an offline CLI decision, resumed review after restart, stale acceptance, policy denials and parallel child outcomes.

### 5. Qualify the local SDK for a stable release

- [x] Run storage contract, migration, multi-process and HTTP tests on the minimum supported and current Python versions. Install a built wheel outside the checkout and exercise the import, CLI and packaged board.
- [x] Measure long histories and contention using a recorded fixture and environment. Add bounded event reads and indexed reply lookup where needed. Record latency, lock waits, failures and database size before and after changes.
- [x] Publish API guarantees, unsupported deployment modes, upgrade steps and error handling. Make release decisions from passing checks and known limitations.

**Development qualification.** All 76 tests passed on macOS arm64 under CPython 3.10 through 3.15. [History tests](tests/test_history.py) exercise cursor reads and indexed replay. [Benchmark results](benchmarks/README.md) record before and after runs. With pip 22.3+, setuptools and wheel installed, run `python3 tools/check_wheel.py` to build offline and exercise an isolated installation. See the [operating guide](docs/reliability.md) for guarantees and recovery limits.

**Release decision.** Keep `0.3.0.dev0` for integration testing. These checks qualify the local SQLite implementation on the tested host. No stable release has been published. Additional deployment environments and downstream deduplication require their own validation.

### 6. Validate acceptance and A2A delivery

- [x] Persist the approver and decision, enforce reviewer ownership, and test refusal across restart, reassignment and new review rounds. See [approval tests](tests/test_approval.py).
- [x] Add an optional snapshot adapter for one text deliverable. Exercise duplicate updates, interruption between result storage and review, cancellation before delivery and task identity across revisions.
- [x] Compare a standalone A2A application with the embedded SDK using the same JSON-RPC peer and process exit. See the [comparison and limitations](docs/a2a.md).
- [ ] Verify a real network interruption, an ambiguous outbound send and remote cancellation against an independent implementation before claiming interoperability.

Keep model clients, broker infrastructure, a general workflow language, and UI expansion outside the core roadmap. Revisit a dependency only when a reproducible application requirement justifies it.
