"""Zero-dependency embedded Web Kanban & Human-in-the-Loop approval console."""

from __future__ import annotations

import json
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.resources import files
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse

from .models import (
    TERMINAL_STATUSES,
    ConcurrencyError,
    ParticipantKind,
    TicketError,
    TicketPermissionError,
    TicketStatus,
)

if TYPE_CHECKING:
    from .hub import TicketHub


_BOARD_COLUMNS = (
    ("Open", (TicketStatus.OPEN,)),
    ("In progress", (TicketStatus.IN_PROGRESS, TicketStatus.IN_REVIEW)),
    ("Waiting for input", (TicketStatus.WAITING_INPUT,)),
    ("Closed", sorted(TERMINAL_STATUSES)),
)


def create_http_server(
    hub: TicketHub,
    *,
    host: str = "127.0.0.1",
    port: int = 8765,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer bound to the given TicketHub."""

    board_html = files("agent_ticket").joinpath("board.html").read_text(encoding="utf-8")

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_json(self, status: int, data: dict[str, Any]) -> None:
            raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _send_html(self, html: str) -> None:
            raw = html.encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _read_json(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length > 0 else b"{}"
            return json.loads(raw.decode("utf-8"))

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path
            if path == "/":
                self._send_html(board_html)
                return
            if path == "/api/state":
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "columns": [
                            {"title": title, "statuses": statuses} for title, statuses in _BOARD_COLUMNS
                        ],
                        "status": {status.name: status.value for status in TicketStatus},
                        "terminalStatuses": sorted(TERMINAL_STATUSES),
                        "humanKind": ParticipantKind.HUMAN.value,
                        "participants": [p.to_dict() for p in hub.list_participants()],
                        "tickets": [t.to_dict() for t in hub.list_tickets()],
                    },
                )
                return
            if path.startswith("/api/tickets/"):
                ticket_id = path[len("/api/tickets/") :].strip("/")
                ticket = hub.get_ticket(ticket_id)
                if ticket is None:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Ticket '{ticket_id}' not found"})
                    return
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ticket": ticket.to_dict(),
                        "events": [e.to_dict() for e in hub.list_events(ticket_id)],
                        "artifacts": [a.to_dict() for a in hub.list_artifacts(ticket_id)],
                        "children": [c.to_dict() for c in hub.list_tickets(parent_id=ticket_id)],
                    },
                )
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

        def do_POST(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path
            try:
                body = self._read_json()
                if path == "/api/tickets":
                    ticket = hub.create_ticket(
                        title=body["title"],
                        goal=body["goal"],
                        created_by=body["created_by"],
                        assignee=body.get("assignee") or None,
                        parent_id=body.get("parent_id") or None,
                        context=body.get("context"),
                    )
                    self._send_json(HTTPStatus.CREATED, {"ticket": ticket.to_dict()})
                    return

                parts = [p for p in path.split("/") if p]
                if len(parts) == 4 and parts[0] == "api" and parts[1] == "tickets":
                    ticket_id, action = parts[2], parts[3]
                    if action == "provide_input":
                        updated = hub.provide_input(
                            ticket_id,
                            actor_id=body["actor_id"],
                            reply=body["reply"],
                            approved=body.get("approved"),
                            expected_version=body["expected_version"],
                        )
                        self._send_json(HTTPStatus.OK, {"ticket": updated.to_dict()})
                        return
                    if action == "comment":
                        evt = hub.comment(
                            ticket_id,
                            actor_id=body["actor_id"],
                            text=body["text"],
                        )
                        self._send_json(HTTPStatus.OK, {"event": evt.to_dict()})
                        return
                    if action == "resolve":
                        updated = hub.resolve(
                            ticket_id,
                            actor_id=body["actor_id"],
                            expected_version=body.get("expected_version"),
                            summary=body.get("summary", "Resolved via Web UI"),
                        )
                        self._send_json(HTTPStatus.OK, {"ticket": updated.to_dict()})
                        return
                    if action == "request_changes":
                        updated = hub.request_changes(
                            ticket_id,
                            actor_id=body["actor_id"],
                            expected_version=body.get("expected_version"),
                            feedback=body.get("feedback", "Changes requested"),
                        )
                        self._send_json(HTTPStatus.OK, {"ticket": updated.to_dict()})
                        return
                    if action == "cancel":
                        updated = hub.cancel(
                            ticket_id,
                            actor_id=body["actor_id"],
                            expected_version=body.get("expected_version"),
                            reason=body.get("reason", "Cancelled via Web UI"),
                        )
                        self._send_json(HTTPStatus.OK, {"ticket": updated.to_dict()})
                        return
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "Unknown endpoint"})
            except ConcurrencyError as exc:
                self._send_json(409, {"error": str(exc)})
            except TicketPermissionError as exc:
                self._send_json(HTTPStatus.FORBIDDEN, {"error": str(exc)})
            except TicketError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            except KeyError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Missing field: {exc}"})
            except json.JSONDecodeError:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Invalid JSON body"})

    return ThreadingHTTPServer((host, port), Handler)


def serve_ui(
    hub: TicketHub,
    *,
    host: str = "127.0.0.1",
    port: int = 8765,
    background: bool = False,
) -> tuple[ThreadingHTTPServer, str] | None:
    """Start the embedded Web UI server in blocking or background mode."""
    server = create_http_server(hub, host=host, port=port)
    actual_port = server.server_address[1]
    url = f"http://{host}:{actual_port}"
    if background:
        thread = threading.Thread(target=server.serve_forever, name="ticket-web-ui", daemon=True)
        thread.start()
        return server, url
    print(f"agent-ticket Web UI listening on {url} (Ctrl+C to stop)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return None
