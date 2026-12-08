"""The experiments (E0-E6) as sequences of runs on the local environment.

Parameters are the agreed experiment matrix; repetitions are kept low (1-3), every run stands on
its own. Hot client = one client id (suffix -hot) shared by all instances; background = many
clients in turn. Two strategies run side by side as two k6 scenarios unless stated otherwise.
"""

import asyncio
import json
import shutil
from collections import Counter
from pathlib import Path
from typing import Any

from srpr.experiments.runner import RESULTS, Run, set_valkey_cpus, steady
from srpr.limiter.keys import client_key, client_slot, key_slot

STRATEGIES = ("fixed", "sliding")


def hot(rate: int, duration: float, vus: int = 100) -> list[dict[str, Any]]:
    return [steady(f"hot-{s}", s, rate, vus, duration, client="hot") for s in STRATEGIES]


def background(rate: int, clients: int, duration: float, vus: int) -> list[dict[str, Any]]:
    return [steady(f"bg-{s}", s, rate, vus, duration, clients=clients) for s in STRATEGIES]


async def e0() -> None:
    """Key partitioning: slots and shards of 10 000 clients, keys from the specification,
    hash tags and a cross-slot operation."""
    run = Run("E0", "slots", {})
    await run.up(limit=100, window_ms=10000)
    owners = run.slot_owners

    def owner(slot: int) -> str:
        return next(n for n, rs in owners.items() if any(a <= slot <= b for a, b in rs))

    per_node = Counter(owner(client_slot(f"client-{i}")) for i in range(10000))
    examples = {
        key: {"slot": key_slot(key), "node": owner(key_slot(key))}
        for key in ("rate:client:A", "rate:client:B", "rate:client:C")
    }
    tagged = {k: key_slot(k) for k in (client_key("A", "fw"), client_key("A", "sw"))}
    proc = await asyncio.create_subprocess_exec(
        "docker", "exec", "rl-valkey-1", "valkey-cli", "-h", "172.25.0.11", "-c",
        "MGET", client_key("A", "fw"), client_key("B", "fw"),
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
    )  # fmt: skip
    crossslot = (await proc.communicate())[0].decode().strip()
    result = {
        "clients_per_node": dict(per_node),
        "spec_keys": examples,
        "hash_tag_slots": tagged,
        "mget_two_clients": crossslot,
    }
    run.params["e0"] = result
    await run.finish()


async def e1(repetitions: int = 3, strategies: tuple[str, ...] = (*STRATEGIES, "naive")) -> None:
    """Concurrent updates: B simultaneous requests of one client spread over 3 instances."""
    for b in (200, 500, 1000):
        for s in strategies:
            for rep in range(1, repetitions + 1):
                run = Run("E1", f"{s}-b{b}-r{rep}", {"burst": b, "strategy": s})
                await run.up(limit=100, window_ms=10000)
                scenario = {"name": "burst", "strategy": s, "burst": b, "client": "hot"}
                await run.start_load([scenario])
                await run.wait_load()
                await run.finish()


async def e2(series: str) -> None:
    """Scaling: standalone vs cluster, increasing rate, one strategy per run.
    Series A: full Valkey; series B: Valkey limited to 0.2 CPU per node. Decision logs are
    removed after the analysis (they reach about 1 GB per run)."""
    rates = (10, 20, 30, 40, 45, 50) if series == "A" else (10, 15, 20, 30, 40)
    cpus = None if series == "A" else 0.2
    try:
        for mode in ("standalone", "cluster"):
            for s in STRATEGIES:
                for k in rates:
                    run = Run("E2", f"{series}-{mode}-{s}-{k}k", {"series": series, "cpus": cpus})
                    await run.up(limit=100, window_ms=10000, mode=mode)
                    await set_valkey_cpus(cpus)
                    scenario = steady("load", s, k * 1000, 900, 40, clients=10000)
                    await run.start_load([scenario], warm=10, log=False)
                    await run.wait_load()
                    await run.finish()
                    shutil.rmtree(run.dir / "decisions")
    finally:
        await set_valkey_cpus(None)


async def e3() -> None:
    """Node failure: kill the primary of the hot client, later start it again."""
    for node_timeout in (2000, 5000, 15000):
        for fail_mode in ("open", "closed"):
            run = Run("E3", f"nt{node_timeout}-{fail_mode}", {})
            await run.up(limit=100, window_ms=10000, fail_mode=fail_mode, node_timeout=node_timeout)
            down_s = max(20, node_timeout / 1000 + 15)
            duration = 20 + down_s + 25
            primary = await run.faults.node_for(f"{run.run_id}-hot")
            await run.start_load(hot(100, duration) + background(800, 100, duration, 350))
            await asyncio.sleep(20)
            run.mark("kill")
            await run.faults.kill(primary)
            await asyncio.sleep(down_s)
            run.mark("start")
            await run.faults.start(primary)
            await run.wait_load()
            await run.finish()
            await run.faults.wait_stable()


async def e4(repetitions: int = 2) -> None:
    """Lost writes at failover: replication of the hot client's primary delayed by D, then kill.
    L/W 1000/60 s so that the whole failover fits in one window of steady admissions."""
    for delay in (0, 100, 500):
        for rep in range(1, repetitions + 1):
            run = Run("E4", f"d{delay}-r{rep}", {"replication_delay_ms": delay})
            await run.up(limit=1000, window_ms=60000, fail_mode="closed")
            topology = await run.faults.wait_stable()  # before the delay, never after it
            primary = await run.faults.node_for(f"{run.run_id}-hot")
            replica = topology.replicas_of(primary)[0]
            await run.faults.delay(primary, delay, only_replication_to=replica)
            await asyncio.sleep(5)  # lag spikes right after the delay is switched on
            await run.start_load(hot(200, 40))
            await asyncio.sleep(4)
            run.mark("kill")
            await run.faults.kill(primary)
            await run.wait_load()
            await run.faults.start(primary)
            await run.finish()
            await run.faults.wait_stable()


async def e5() -> None:
    """Network partition: the hot client's primary cut off from the cluster for 20 s while the
    instances still reach it."""
    for min_replicas in (0, 1):
        for fail_mode in ("open", "closed"):
            params = {"min_replicas_to_write": min_replicas}
            run = Run("E5", f"mr{min_replicas}-{fail_mode}", params)
            await run.up(limit=1000, window_ms=60000, fail_mode=fail_mode)
            await run.faults.config_set("all", "min-replicas-to-write", min_replicas)
            # The default lag of 10 s would never stop writes within the partition.
            await run.faults.config_set("all", "min-replicas-max-lag", 2)
            primary = await run.faults.node_for(f"{run.run_id}-hot")
            await run.start_load(hot(100, 50))
            await asyncio.sleep(4)
            run.mark("partition")
            await run.faults.partition(primary, run.faults.other_nodes(primary))
            await asyncio.sleep(20)
            run.mark("heal")
            await run.faults.heal(primary)
            await run.wait_load()
            await run.finish()
            await run.faults.config_set("all", "min-replicas-to-write", 0)
            await run.faults.config_set("all", "min-replicas-max-lag", 10)
            await run.faults.wait_stable()


async def e6() -> None:
    """Slow node: network delay on one primary for 15 s under background load.
    301 clients: not divisible by 3, so every client reaches every instance."""
    for delay in (20, 100, 600):
        run = Run("E6", f"d{delay}", {"delay_ms": delay})
        await run.up(limit=100, window_ms=10000)
        primary = (await run.faults.wait_stable()).primaries()[0]
        run.params["slow_node"] = primary
        await run.start_load(background(1000, 301, 30, 400))
        await asyncio.sleep(8)
        run.mark("delay")
        await run.faults.delay(primary, delay)
        await asyncio.sleep(15)
        run.mark("clear")
        await run.faults.clear_delay(primary)
        await run.wait_load()
        await run.finish()


EXPERIMENTS = {"e0": e0, "e1": e1, "e3": e3, "e4": e4, "e5": e5, "e6": e6}


def latest_runs() -> list[Path]:
    """Directories of finished runs (with analysis.json), oldest first."""
    return sorted(p.parent for p in RESULTS.glob("*/analysis.json"))


def load_analysis(run_dir: Path) -> dict[str, Any]:
    return json.loads((run_dir / "analysis.json").read_text())
