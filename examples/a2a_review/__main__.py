"""Run the same review twice with a real process exit after the first refusal."""
import asyncio
import os
import subprocess
import sys
import tempfile
from contextlib import closing
from importlib import import_module
from pathlib import Path

from a2a.types import GetTaskRequest

from .peer import peer, send


def check(condition, reason):
    if not condition:
        raise RuntimeError(reason)


async def run(mode, directory, first):
    workflow = import_module(f".{mode}", __package__).Workflow
    async with peer(directory) as client:
        with closing(workflow(directory)) as work:
            if first:
                question = await send(client, "prepare")
                version = work.receive(question)
                check(work.reply(version, "500"), "Missing answer")
                task_id, context = work.previous()
                v1 = await send(client, work.instruction(), task_id=task_id, context_id=context)
                version = work.receive(v1)
                check(work.reply(version, "300", False), "Lost rejection")
                (directory / "operator-version").write_text(str(version))
                os._exit(23)  # No cleanup or reviewer turn. Only committed state survives.

            check(work.blocked(), "Refusal bypassed after restart")
            work.resume()
            task_id, context = work.previous()
            original = await client.get_task(GetTaskRequest(id=task_id))
            check(original.context_id == context, "Lost task binding")
            v2 = await send(client, work.instruction(), context_id=context, references=[task_id])
            check(v2.id != task_id and v2.context_id == context, "Invalid refinement")
            check(v2.artifacts[0].parts[0].text == "rate_limit = 300", "Lost change request")
            version = work.receive(v2)
            stale = int((directory / "operator-version").read_text())
            check(not work.reply(stale, "Late approval", True), "Accepted stale decision")
            check(work.reply(version, "Approved", True), "Lost approval")
            work.resume()
            check(work.accepted() == v2.artifacts[0].artifact_id, "Accepted wrong artifact")
            check(work.accepted() != original.artifacts[0].artifact_id, "Reused old artifact")
            print(f"{mode}: input -> V1 refused -> restart -> stale approval blocked -> V2 accepted")


def compare():
    for mode in ("standalone", "tickets"):
        with tempfile.TemporaryDirectory() as tmp:
            child = subprocess.run(
                [sys.executable, "-m", __package__, mode, tmp], timeout=30, check=False,
            )
            check(child.returncode == 23, f"{mode} failed before the crash point")
            asyncio.run(run(mode, Path(tmp), False))


if __name__ == "__main__":
    if len(sys.argv) == 1:
        compare()
    else:
        mode, path = sys.argv[1:]
        if mode not in {"standalone", "tickets"}:
            raise ValueError("Unknown workflow")
        asyncio.run(run(mode, Path(path), True))
