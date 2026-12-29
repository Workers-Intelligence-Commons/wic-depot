"""An operation killed at one step of its work, as a power cut or a kill would."""

import json
import signal
import subprocess
import sys

CUT = """import json, os, signal, sys
sys.path[:0] = {path!r}
import apsw
left = {at}
def step(*_):
    global left
    left -= 1
    if left == 0:
        os.kill(os.getpid(), signal.SIGKILL)
    return True
WRITES = {{"os.rename", "os.remove", "os.mkdir", "dock"}}
apsw.connection_hooks.append(lambda con: setattr(con, "exec_trace", step))
sys.addaudithook(lambda event, args: step() if event in WRITES or event == "open" and args[1] and "w" in str(args[1])
                 else None)
from depot import Depot
from operations import {operation} as operation
operation({opened})
print(json.dumps(left))
"""


def cut(address: str, operation, at: int, opened: bool = True) -> int | None:
    """operation run over the depot, or its address unless opened, in a process killed at its step number at, a statement of SQLite or a file
    written, renamed or removed, or a call to the dock, before it and after it: how many steps were left, None when it was killed."""
    script = CUT.format(path=[str(one) for one in sys.path], at=at, operation=operation.__name__, address=address,
                        opened=f"Depot.open({address!r})" if opened else repr(address))
    ended = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=120)
    assert ended.returncode in (0, -signal.SIGKILL), ended.stderr
    return None if ended.returncode else json.loads(ended.stdout)
