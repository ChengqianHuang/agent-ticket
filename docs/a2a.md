# A2A task delivery and local review

Use [A2A](https://a2a-protocol.org/latest/topics/life-of-a-task/) alone when the service owns the entire lifecycle or an existing system already tracks acceptance. Use the optional bridge when a local owner needs to accept work across multiple remote tasks. The service can finish producing a patch while the local ticket remains open for review.

## Reproduce the comparison

From a checkout, in a fresh virtual environment with Python 3.10 or later, run the following commands.

```sh
python -m pip install -e '.[a2a-demo]'
python -m examples.a2a_review
python -m unittest discover -s tests -p 'test_a2a.py' -v
```

The [driver](../examples/a2a_review/__main__.py) runs two clients against the [same deterministic service](../examples/a2a_review/peer.py). Both use the official Python SDK 1.4.1, JSON-RPC over an in-process HTTPX ASGI transport and a persistent A2A DatabaseTaskStore. Each run starts with fresh temporary files. No model, credentials or listening socket are needed.

1. The remote author asks for a limit. The operator supplies 500. The same remote task delivers V1.
2. The operator refuses V1 and asks for 300. The child process exits abruptly after persisting the refusal, before reviewer processing.
3. A new process checks that acceptance is blocked, resumes the review, reloads the original task with GetTask and requests a revision. The new message keeps the context and references the first task.
4. The reviewer receives V2. The driver tries an approval with the old prompt version, verifies rejection, then approves the current version. Both implementations must accept exactly the second remote artifact.

### What the exercise measures

| Local application | Local business logic | Nonblank, non-comment lines |
| --- | --- | ---: |
| [A2A with application SQLite](../examples/a2a_review/standalone.py) | Single review row, phase transitions, version checks, conditional acceptance | 69 |
| [A2A with agent-ticket](../examples/a2a_review/tickets.py) | Participant routing, delivery bridge, reviewer handler and replies | 65 |

Both passed the scenario on CPython 3.14.7. Counts include imports and docstrings, exclude the shared driver, peer and library implementations, and depend on formatting. The example shows little difference in application size. The standalone path is deliberately small and serial. It does not implement inboxes, general event replay, handler leases or multiple concurrent reviews. The exercise does not measure throughput, network reliability or interoperability with an independent implementation.

## Use the bridge

Install `pip install -e '.[a2a]'` for the adapter alone. The application authenticates the peer, owns the async client and hands a full `a2a.types.Task` snapshot to a synchronous author handler. Keep the HTTP client outside the ticket transaction. Use a stable, non-secret endpoint identifier scoped to the service and tenant.

```python
from agent_ticket.a2a import A2AReview

bridge = A2AReview("gateway-author", reviewer_id="reviewer", approver_id="owner")

def receive_author_response(ctx, task):
    bridge.bind(ctx, task)  # Only for a response to our outbound request
    return bridge.apply(ctx, task)
```

- Use the SQLite backend. Reserve `a2a.task.json` and `a2a.result.json` for the bridge. Bind once per round and use `apply` alone for subsequent trusted snapshots. Read `task_links(hub.list_artifacts(ticket_id))` to recover the endpoint, task, context and round. The binding artifact also carries the local execution ID in durable mode. The host must check the source of every snapshot.
- One ticket follows one endpoint and context. Each revision needs a fresh task. Binding and result writes use ticket-scoped effect keys. A retry can recover after the result write and before review submission. A conflicting payload raises `IdempotencyConflict`. Unexpected identities and stale turns raise `ConcurrencyError`.
- A text input request goes to the configured owner. Repeated message IDs for the same task do not create another question. The host sends the reply to that task. A completed task must contain one identified text artifact. The bridge stores its text, name and remote IDs together, then requests review. Local acceptance pins the JSON artifact. File downloads, streaming deltas and multiple outputs are outside this adapter.
- A return of `None` means no local transition. Inspect the remote state. The host handles pending work, authentication, cancellation, failure and rejection. Schedule another turn with `resume_ticket` when a new snapshot is available for an idle author. Local cancellation prevents a late completion from reopening the ticket. It does not cancel the remote operation.
- If a send times out before binding, reconcile with the service before retrying. The adapter cannot guarantee a single remote execution. After binding, reconnect by fetching the known task. The example tests a process exit after a committed decision. It does not simulate a TCP outage or an ambiguous outbound send.
