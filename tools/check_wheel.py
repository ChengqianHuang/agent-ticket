"""Build with the current environment, then test the wheel in an isolated temporary venv."""

import shutil
import subprocess
import sys
import tempfile
import venv
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SMOKE = """
from importlib.util import find_spec
from pathlib import Path
import sys
import urllib.request
import agent_ticket

assert Path(agent_ticket.__file__).is_relative_to(sys.prefix)
assert find_spec("agent_ticket.a2a") is not None
assert find_spec("a2a") is None
hub = agent_ticket.TicketHub(db_path="wheel.db", durable=True, auto_dispatch=False)
try:
    hub.register_human("reader", "Reader")
    hub.register_agent("writer", "Writer", lambda ctx: ctx.resolve("installed"))
    ticket = hub.create_ticket("Wheel", "Verify", created_by="reader", assignee="writer")
    assert hub.run_pending() == 1
    assert hub.get_ticket(ticket.id).result_summary == "installed"
    server, url = hub.serve_ui(port=0, background=True)
    try:
        with urllib.request.urlopen(url, timeout=5) as response:
            assert b"renderInspector" in response.read()
    finally:
        server.shutdown()
        server.server_close()
finally:
    hub.close()
"""


def check(path):
    source = path / "source"
    source.mkdir()
    for name in ("pyproject.toml", "LICENSE", "README.md"):
        shutil.copy2(ROOT / name, source)
    shutil.copytree(
        ROOT / "agent_ticket", source / "agent_ticket", ignore=shutil.ignore_patterns("__pycache__")
    )
    subprocess.run(
        [
            sys.executable,
            "-m",
            "pip",
            "wheel",
            "--no-build-isolation",
            "--no-deps",
            "--no-index",
            "--no-cache-dir",
            str(source),
        ],
        cwd=path,
        check=True,
    )
    (wheel,) = path.glob("*.whl")
    env = path / "env"
    venv.create(env, symlinks=sys.platform != "win32")
    binaries = env / ("Scripts" if sys.platform == "win32" else "bin")
    python = binaries / "python"
    subprocess.run(
        [sys.executable, "-m", "pip", "--python", python, "install", "--no-index", "--no-deps", wheel],
        cwd=path,
        check=True,
    )
    subprocess.run([python, "-I", "-c", SMOKE], cwd=path, check=True, timeout=30)
    result = subprocess.run(
        [binaries / "agent-ticket", "--db", "wheel.db", "list"],
        cwd=path,
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert "Wheel" in result.stdout and "[done" in result.stdout
    print(f"Verified installed {wheel.name}, CLI, SQLite dispatch and HTTP board")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        check(Path(directory))
