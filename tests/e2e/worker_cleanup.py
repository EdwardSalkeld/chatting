"""Stop detached supervisor process groups owned by a private test fixture."""

import fcntl
import json
import os
from pathlib import Path
import signal
import time


def _try_lock(fd: int) -> bool:
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return False
    return True


def stop_test_supervisors(db_path: Path) -> None:
    # Call only after stopping the fixture's manager, so it cannot create slots.
    for marker in Path(f"{db_path}.supervisors").glob("supervisor-*.lock"):
        try:
            with marker.open() as lock:
                if _try_lock(lock.fileno()):
                    continue  # A stale marker's PID may have been reused.
                pid = json.load(lock)["pid"]
                if type(pid) is not int or pid <= 1:
                    raise ValueError(f"Invalid supervisor PID in {marker}")
                os.killpg(pid, signal.SIGKILL)
                # SIGKILL is asynchronous. Keep the fixture directory alive
                # until the supervisor releases its lifetime lock.
                deadline = time.monotonic() + 5
                while not _try_lock(lock.fileno()):
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"Supervisor {pid} did not stop")
                    time.sleep(0.01)
        except FileNotFoundError, ProcessLookupError:
            pass
