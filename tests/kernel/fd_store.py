#!/usr/bin/env python3
"""Runs a command as systemd runs a service with Restart=always and a file descriptor store.

Usage: fd_store.py <pidfile> <command...>

The command gets NOTIFY_SOCKET. Each descriptor it sends with FDSTORE=1 is kept under its
FDNAME, and FDSTOREREMOVE=1 closes those kept under FDNAME. When the command exits it runs
again after a second, with the kept descriptors from 3 on, named by LISTEN_FDNAMES, as systemd
passes them, or once <pidfile>.hold is gone. The pid of the command that runs is in <pidfile>.
SIGTERM goes on to the command, and ends this process once the command exits.
"""

import array
import contextlib
import os
import signal
import socket
import sys
import tempfile
import time
from pathlib import Path
from types import FrameType

FIRST_FD = 3
HIGH_FD = 1000

Kept = list[tuple[str, int]]


def log(msg: str) -> None:
    """Write msg to standard error."""
    print(f"fd_store: {msg}", file=sys.stderr, flush=True)


def launch(cmd: list[str], notify: Path, kept: Kept) -> int:
    """Start cmd with the kept descriptors from 3 on, and return its pid."""
    pid = os.fork()
    if pid:
        return pid
    try:
        high = [os.dup2(fd, HIGH_FD + i, inheritable=False) for i, (_, fd) in enumerate(kept)]
        for i, fd in enumerate(high):
            os.dup2(fd, FIRST_FD + i, inheritable=True)
        os.closerange(FIRST_FD + len(high), HIGH_FD + len(high) + 1)
        env = dict(os.environ, NOTIFY_SOCKET=str(notify))
        if kept:
            env.update(
                LISTEN_FDS=str(len(kept)),
                LISTEN_FDNAMES=":".join(name for name, _ in kept),
                LISTEN_PID=str(os.getpid()),
            )
        os.execvpe(cmd[0], cmd, env)
    finally:
        os._exit(127)


def take(sock: socket.socket, kept: Kept) -> None:
    """Read the messages waiting on the notify socket into kept."""
    while True:
        try:
            msg, ancillary, _, _ = sock.recvmsg(4096, socket.CMSG_SPACE(64 * 4))
        except BlockingIOError:
            return
        fds = array.array("i")
        for level, kind, data in ancillary:
            if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
                fds.frombytes(data[: len(data) - len(data) % fds.itemsize])
        fields = dict(line.split("=", 1) for line in msg.decode().splitlines() if "=" in line)
        name = fields.get("FDNAME", "stored")
        if fields.get("FDSTORE") == "1":
            kept.extend((name, fd) for fd in fds)
            log(f"kept {len(fds)} as {name}")
            continue
        for fd in fds:
            os.close(fd)
        if fields.get("FDSTOREREMOVE") == "1":
            gone = [fd for n, fd in kept if n == name]
            kept[:] = [(n, fd) for n, fd in kept if n != name]
            for fd in gone:
                os.close(fd)
            log(f"closed {len(gone)} kept as {name}")


def main() -> None:
    """Run the command until SIGTERM."""
    pidfile, cmd = Path(sys.argv[1]), sys.argv[2:]
    notify = Path(tempfile.mkdtemp(prefix="fd_store.")) / "notify"
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
    sock.bind(str(notify))
    sock.setblocking(False)  # noqa: FBT003
    kept: Kept = []
    state = {"stopping": False, "pid": 0}

    def on_term(_sig: int, _frame: FrameType | None) -> None:
        state["stopping"] = True
        if state["pid"] > 0:
            with contextlib.suppress(ProcessLookupError):
                os.kill(state["pid"], signal.SIGTERM)

    signal.signal(signal.SIGTERM, on_term)
    while True:
        state["pid"] = launch(cmd, notify, kept)
        new = pidfile.with_name(pidfile.name + ".new")
        new.write_text(f"{state['pid']}\n")
        new.replace(pidfile)
        while True:
            take(sock, kept)
            done, status = os.waitpid(state["pid"], os.WNOHANG)
            if done:
                break
            time.sleep(0.05)
        take(sock, kept)
        log(f"{cmd[0]} exited with {os.waitstatus_to_exitcode(status)}, {len(kept)} kept")
        time.sleep(1)
        hold = pidfile.with_name(pidfile.name + ".hold")
        while hold.exists() and not state["stopping"]:
            time.sleep(0.05)
        if state["stopping"]:
            return


if __name__ == "__main__":
    main()
