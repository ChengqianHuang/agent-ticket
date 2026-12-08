# agent-ticket — A ticket SDK for multi-agent and human–agent collaboration

English · [简体中文](README.zh-CN.md)

Coordinate work through tickets. Each ticket records a goal, an assignee, a history of decisions, and the resulting artifacts. An agent can delegate a subticket, ask a person for input, or submit work for review.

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

## Storage and dispatch

`TicketHub()` uses an in-memory SQLite database. Pass `db_path="tickets.db"` to persist tickets, events, and artifacts. To inspect an inbox from another process that shares the file, run:

```bash
python3 -m agent_ticket --db tickets.db inbox editor
```

Dispatch runs inside the Hub process. Replies submitted through a Hub with registered handlers, including its embedded board, can resume work immediately. A standalone CLI reply updates the database. The application must notify its worker to continue. After a restart, register the handlers again and dispatch work that needs to resume.

Set `max_depth` to limit nesting and `max_hops` to limit handoffs. For tickets with a TTL, call `check_expired_tickets()` to check for expiry and escalate overdue work.

## Upgrading from 0.1 to 0.2

Submit the version displayed with the prompt as `expected_version` (CLI: `--expected-version`). When retrying, use the same actor, version, and reply. Replaying an accepted response records it only once. On a conflict, show the updated prompt before requesting a new decision. The SDK raises `ConcurrencyError`; HTTP clients receive 409. Existing SQLite databases remain compatible.

## License

[MIT](LICENSE)
