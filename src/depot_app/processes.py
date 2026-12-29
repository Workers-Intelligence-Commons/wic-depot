"""What every process the depot starts does first (bound): it ends when the
process that started it does, however that one ended, and leaves Ctrl+C to
it."""

import multiprocessing
import os
import signal
import sys
import threading


def bound():
    """End this process as soon as its parent is gone, and ignore Ctrl+C, which the parent answers."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    parent = multiprocessing.parent_process()

    def watch():
        parent.join()
        os._exit(1)
    threading.Thread(target=watch, name="parent", daemon=True).start()


def capped(more: int):
    """Cap what this process holds at more bytes past what it holds now, on
    Linux, where the system counts them: past it, an allocation fails."""
    if sys.platform != "linux":
        return
    import resource
    limit = held() + more
    resource.setrlimit(resource.RLIMIT_DATA, (limit, limit))


def held() -> int:
    """The bytes of data this process holds now, as the system's limit counts them (Linux)."""
    with open("/proc/self/status", encoding="utf-8") as status:
        found = next(line for line in status if line.startswith("VmData:"))
    return int(found.split()[1]) * 1024
