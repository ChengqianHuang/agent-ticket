"""A2A client plus the minimum local business state for one serial review."""
import sqlite3

from a2a.types import TaskState


class Workflow:
    def __init__(self, directory):
        self.db = sqlite3.connect(directory / "review.db")
        self.db.row_factory = sqlite3.Row
        with self.db:
            self.db.execute("""CREATE TABLE IF NOT EXISTS review (
                id INTEGER PRIMARY KEY, version INTEGER, phase TEXT, task TEXT, context TEXT,
                candidate TEXT, accepted TEXT, feedback TEXT, approved INTEGER
            )""")
            self.db.execute("INSERT OR IGNORE INTO review(id,version,phase) VALUES (1,0,'new')")

    def close(self):
        self.db.close()

    def current(self):
        return self.db.execute("SELECT * FROM review WHERE id=1").fetchone()

    def receive(self, task):
        row = self.current()
        if row["phase"] == "new" and task.status.state == TaskState.TASK_STATE_INPUT_REQUIRED:
            phase, candidate = "input", None
        elif task.status.state == TaskState.TASK_STATE_COMPLETED:
            if task.context_id != row["context"]:
                raise ValueError("Wrong context")
            same_task = row["task"] == task.id
            if (row["phase"], same_task) not in {("author", True), ("revise", False)}:
                raise ValueError("Unexpected delivery")
            phase, candidate = "review", task.artifacts[0].artifact_id
        else:
            raise ValueError("Unexpected task state")
        with self.db:
            updated = self.db.execute(
                """UPDATE review SET version=version+1,phase=?,task=?,context=?,candidate=?,approved=NULL
                   WHERE id=1 AND version=?""",
                (phase, task.id, task.context_id, candidate, row["version"]),
            )
            if not updated.rowcount:
                raise RuntimeError("Concurrent delivery")
        return row["version"] + 1

    def reply(self, version, text, decision=None):
        before, after = ("input", "author") if decision is None else ("review", "decided")
        with self.db:
            return bool(self.db.execute(
                """UPDATE review SET version=version+1,phase=?,feedback=?,approved=?
                   WHERE id=1 AND version=? AND phase=?""",
                (after, text, decision, version, before),
            ).rowcount)

    def accept(self):
        with self.db:
            return bool(self.db.execute(
                """UPDATE review SET version=version+1,phase='done',accepted=candidate
                   WHERE id=1 AND phase='decided' AND approved=1"""
            ).rowcount)

    def resume(self):
        if not self.accept():
            with self.db:
                self.db.execute(
                    """UPDATE review SET version=version+1,phase='revise'
                       WHERE id=1 AND phase='decided' AND approved=0"""
                )

    def blocked(self):
        return not self.accept()

    def instruction(self):
        return self.current()["feedback"]

    def previous(self):
        row = self.current()
        return row["task"], row["context"]

    def accepted(self):
        return self.current()["accepted"]
