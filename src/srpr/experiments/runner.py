"""Building blocks of one run: the Compose environment, the k6 load and the run directory."""

import asyncio
import json
import os
import platform
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from srpr.faults import Faults

COMPOSE = ["docker", "compose", "-f", "infra/local/compose.yaml", "--profile", "standalone"]
K6_IMAGE = "grafana/k6:2.4.0"
VALKEY_IMAGE = "valkey/valkey:9.2.0"
K6_ADDRESS = "172.25.0.50"
INSTANCES = ("172.25.0.31:8080", "172.25.0.32:8080", "172.25.0.33:8080")
STANDALONE = "172.25.0.20:6379"
VALKEY_CONTAINERS = ("rl-valkey-standalone", *(f"rl-valkey-{n}" for n in range(1, 7)))
RESULTS = Path("results")
LOAD_SCRIPT = Path(__file__).with_name("load.js")
# The decision log is written every 0.2 s; this leaves time for the last batch.
LOG_FLUSH_S = 1.5


def now_ms() -> int:
    """Host wall clock in ms, the clock of the decision log and of the fault events."""
    return time.time_ns() // 1_000_000


def steady(
    name: str,
    strategy: str,
    rate: int,
    vus: int,
    duration: float,
    *,
    clients: int = 0,
    client: str = "",
    start: float = 0,
) -> dict[str, Any]:
    """A constant-arrival-rate scenario of load.js (one hot ``client`` or ``clients`` in turn)."""
    return {
        "name": name,
        "strategy": strategy,
        "rate": rate,
        "vus": vus,
        "duration": duration,
        "start": start,
        "clients": clients,
        "client": client,
    }


def _run(args: list[str], env: dict[str, str] | None = None) -> str:
    result = subprocess.run(args, env=env, capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError(f"{' '.join(args[:4])}... failed: {result.stderr[-2000:]}")
    return result.stdout


class Run:
    """One run: create it, call ``up``, run the load and the faults, then ``finish``."""

    def __init__(self, experiment: str, variant: str, params: dict[str, Any]) -> None:
        self.experiment = experiment
        self.variant = variant
        self.params = params
        self.run_id = f"{time.strftime('%Y%m%d-%H%M%S')}-{experiment}-{variant}"
        self.dir = RESULTS / self.run_id
        (self.dir / "client").mkdir(parents=True)
        self.faults = Faults(self.dir / "events.jsonl")
        self.marks: dict[str, int] = {}
        self.started = time.strftime("%Y-%m-%dT%H:%M:%S%z")
        self.slot_owners: dict[str, list[list[int]]] = {}
        self._k6: asyncio.subprocess.Process | None = None

    def mark(self, name: str) -> None:
        """Remember the host time of an event (e.g. the moment just before a fault)."""
        self.marks[name] = now_ms()

    async def up(
        self,
        *,
        limit: int,
        window_ms: int,
        fail_mode: str = "open",
        mode: str = "cluster",
        node_timeout: int = 5000,
        request_timeout_ms: int = 500,
    ) -> None:
        """Start (or reconfigure) the environment for this run and wait for a stable cluster.

        Every parameter is passed on every call: Compose recreates only the containers whose
        configuration changed (nodes for NODE_TIMEOUT, instances for the others).
        """
        env = dict(
            os.environ,
            RUN_ID=self.run_id,
            RL_LIMIT=str(limit),
            RL_WINDOW_MS=str(window_ms),
            FAIL_MODE=fail_mode,
            VALKEY_MODE=mode,
            NODE_TIMEOUT=str(node_timeout),
            VALKEY_REQUEST_TIMEOUT_MS=str(request_timeout_ms),
        )
        env.pop("VALKEY_NODES", None)
        if mode == "standalone":
            env["VALKEY_NODES"] = STANDALONE
        self.params.update(
            limit=limit,
            window_ms=window_ms,
            fail_mode=fail_mode,
            valkey_mode=mode,
            node_timeout=node_timeout,
            request_timeout_ms=request_timeout_ms,
        )
        # --build: an image built from older code would lack newer strategies (404 for them).
        up = [*COMPOSE, "up", "-d", "--wait", "--build"]
        try:
            await asyncio.to_thread(_run, up, env)
        except RuntimeError:
            # Seen once right after a rebuild: --wait checked a container while it was being
            # replaced ("has no healthcheck configured"); a second call finds them healthy.
            await asyncio.to_thread(_run, up, env)
        topology = await self.faults.wait_stable()
        self.slot_owners = {
            n.name: [list(r) for r in n.slots] for n in topology.nodes if n.role == "primary"
        }
        await self.faults.save_snapshot(self.dir, "before")

    async def start_load(
        self, scenarios: list[dict[str, Any]], *, warm: float = 0, log: bool = True
    ) -> None:
        """Start k6 in the background; ``log`` writes one CSV line per request."""
        out = (self.dir / "client").resolve()
        args = [
            "docker", "run", "--rm", "--name", "rl-k6", "--user", f"{os.getuid()}:{os.getgid()}",
            "--network", "rl", "--ip", K6_ADDRESS,
            "-v", f"{LOAD_SCRIPT.resolve()}:/load.js:ro", "-v", f"{out}:/out",
            # Without a bound k6 uses every CPU of the host and its own GC pauses inflate p99.
            "-e", "GOMAXPROCS=8",
            "-e", f"TARGETS={','.join(INSTANCES)}", "-e", f"RUN_ID={self.run_id}",
            "-e", f"WARM={warm}", "-e", f"LOG={int(log)}",
            "-e", f"SCENARIOS={json.dumps(scenarios)}",
            K6_IMAGE, "run", "--quiet", "--no-color",
        ]  # fmt: skip
        if log:
            args += ["--console-output", "/out/requests.csv", "--log-format", "raw"]
        args.append("/load.js")
        self.params.update(scenarios=scenarios, warm=warm)
        self.mark("load_start")
        self._k6 = await asyncio.create_subprocess_exec(
            *args, stdout=asyncio.subprocess.PIPE, stderr=subprocess.STDOUT
        )

    async def wait_load(self) -> None:
        """Wait until k6 ends."""
        assert self._k6 is not None
        output, _ = await self._k6.communicate()
        (self.dir / "client" / "k6.txt").write_bytes(output)
        code = self._k6.returncode
        self.mark("load_end")
        if code not in (0, 99):  # 99: a threshold failed, never expected here
            raise RuntimeError(f"k6 exited with {code}, see {self.dir / 'client/k6.txt'}")

    async def finish(self) -> Path:
        """Snapshot the cluster, write run.json and analysis.json; returns the run directory."""
        from srpr.experiments.analysis import analyze

        await asyncio.sleep(LOG_FLUSH_S)
        await self.faults.save_snapshot(self.dir, "after")
        sha = _run(["git", "rev-parse", "HEAD"]).strip()
        dirty = bool(_run(["git", "status", "--porcelain", "--untracked-files=no"]).strip())
        run = {
            "run_id": self.run_id,
            "experiment": self.experiment,
            "variant": self.variant,
            "started_at": self.started,
            "finished_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "git_sha": sha,
            "git_dirty": dirty,
            "versions": {
                "valkey": VALKEY_IMAGE,
                "k6": K6_IMAGE,
                "python": sys.version.split()[0],
                "system": platform.platform(),
            },
            "environment": "local",
            "params": self.params,
            "marks": self.marks,
            "slot_owners": self.slot_owners,
        }
        (self.dir / "run.json").write_text(json.dumps(run, indent=1))
        result = await asyncio.to_thread(analyze, self.dir)
        print(self.run_id, json.dumps(result["summary"]), flush=True)
        return self.dir


async def set_valkey_cpus(cpus: float | None) -> None:
    """Limit every Valkey container to ``cpus`` CPUs; None restores all host CPUs."""
    value = str(cpus) if cpus is not None else str(os.cpu_count())
    await asyncio.to_thread(_run, ["docker", "update", "--cpus", value, *VALKEY_CONTAINERS])
