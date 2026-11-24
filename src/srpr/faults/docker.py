"""Execution of Docker CLI commands.

The only place where the fault injector starts processes. A backend for remote machines needs
one executor per machine (each node is reached through the Docker of its own VM, e.g. over ssh),
not one shared instance as in the local environment.
"""

import asyncio
from collections.abc import Sequence


class FaultError(Exception):
    """A fault injection or cluster inspection operation failed."""


class CommandError(FaultError):
    """A command exited with a non-zero code or did not finish in time."""

    def __init__(self, command: Sequence[str], returncode: int | None, output: str) -> None:
        self.command = list(command)
        self.returncode = returncode  # None: killed after the timeout
        self.output = output  # stderr (stdout if stderr was empty), stripped
        status = "timed out" if returncode is None else f"exit {returncode}"
        super().__init__(f"{' '.join(self.command)}: {status}: {output}")


class Docker:
    """Runs Docker CLI commands as asyncio subprocesses."""

    def __init__(self, executable: str = "docker", timeout: float = 30.0) -> None:
        self.executable = executable
        self.timeout = timeout  # default limit of one command, seconds

    async def run(
        self, *args: str, input: str | None = None, time_limit: float | None = None
    ) -> str:
        """Runs ``docker ARGS`` and returns its stdout.

        Raises CommandError with the command's stderr on a non-zero exit code, and when the
        command does not finish within time_limit seconds (default: self.timeout; the process is
        killed then).
        """
        command = [self.executable, *args]
        limit = self.timeout if time_limit is None else time_limit
        proc = await asyncio.create_subprocess_exec(
            *command,
            stdin=asyncio.subprocess.PIPE if input is not None else asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            async with asyncio.timeout(limit):
                out, err = await proc.communicate(input.encode() if input is not None else None)
        except TimeoutError:
            raise CommandError(command, None, f"no result within {limit} s") from None
        finally:
            if proc.returncode is None:
                proc.kill()
        if proc.returncode != 0:
            text = (err or out).decode(errors="replace").strip()
            raise CommandError(command, proc.returncode, text)
        return out.decode(errors="replace")
