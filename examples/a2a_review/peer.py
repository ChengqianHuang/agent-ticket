"""A deterministic A2A JSON-RPC service. Both workflows use the same client and server."""
from contextlib import asynccontextmanager
from uuid import uuid4

import httpx
from a2a.client import ClientConfig, ClientFactory
from a2a.server.agent_execution import AgentExecutor
from a2a.server.request_handlers import DefaultRequestHandler
from a2a.server.routes import create_jsonrpc_routes
from a2a.server.tasks import DatabaseTaskStore, TaskUpdater
from a2a.types import (
    AgentCapabilities, AgentCard, AgentInterface, AgentSkill, Message, Part, Role,
    SendMessageRequest, Task, TaskState, TaskStatus,
)
from a2a.utils.constants import TransportProtocol
from sqlalchemy.ext.asyncio import create_async_engine
from starlette.applications import Starlette

ENDPOINT = "https://patch.example/rpc"
CARD = AgentCard(
    name="Patch author", description="Prepare a gateway limit patch", version="1",
    supported_interfaces=[
        AgentInterface(url=ENDPOINT, protocol_binding=TransportProtocol.JSONRPC, protocol_version="1.0")
    ],
    skills=[AgentSkill(id="patch", name="Patch", description="Update the limit", tags=["gateway"])],
    default_input_modes=["text/plain"], default_output_modes=["text/plain"],
    capabilities=AgentCapabilities(),
)


class Author(AgentExecutor):
    async def execute(self, context, event_queue):
        updater = TaskUpdater(event_queue, context.task_id, context.context_id)
        if context.current_task is None:
            await event_queue.enqueue_event(Task(
                id=context.task_id, context_id=context.context_id, history=[context.message],
                status=TaskStatus(state=TaskState.TASK_STATE_SUBMITTED),
            ))
        if context.get_user_input() == "prepare":
            await updater.requires_input(updater.new_agent_message([Part(text="Which limit?")]))
            return
        limit = int(context.get_user_input())
        await updater.add_artifact([Part(text=f"rate_limit = {limit}")], name="gateway.conf")
        await updater.complete()

    async def cancel(self, context, event_queue):
        await TaskUpdater(event_queue, context.task_id, context.context_id).cancel()


@asynccontextmanager
async def peer(directory):
    engine = create_async_engine(f"sqlite+aiosqlite:///{directory / 'remote.db'}")
    handler = DefaultRequestHandler(Author(), DatabaseTaskStore(engine), CARD)
    app = Starlette(routes=create_jsonrpc_routes(handler, "/rpc"))
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
            yield ClientFactory(ClientConfig(httpx_client=http, streaming=False)).create(CARD)
    finally:
        await handler.aclose()
        await engine.dispose()


async def send(client, text, *, task_id="", context_id="", references=()):
    message = Message(
        role=Role.ROLE_USER, parts=[Part(text=text)], message_id=uuid4().hex,
        task_id=task_id, context_id=context_id, reference_task_ids=references,
    )
    responses = [item async for item in client.send_message(SendMessageRequest(message=message))]
    if len(responses) != 1 or not responses[0].HasField("task"):
        raise RuntimeError("This example expects one non-streaming Task response")
    return responses[0].task
