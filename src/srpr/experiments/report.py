"""Result report: tables (docs/wyniki/README.md) and plots (docs/wyniki/*.png) from the analyses
of all finished runs in results/. Repetitions of one variant (run ids ending in -rN) are combined:
the tables show the mean and, in brackets, the range."""

import re
import statistics
from collections import defaultdict
from collections.abc import Callable
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from srpr.experiments.scenarios import latest_runs, load_analysis  # noqa: E402

OUT = Path("docs/wyniki")
STRATEGIES = ("naive", "fixed", "sliding")


def _groups() -> dict[str, dict[str, list[dict[str, Any]]]]:
    """Analyses by experiment and by variant without the repetition suffix."""
    groups: dict[str, dict[str, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    for run_dir in latest_runs():
        a = load_analysis(run_dir)
        groups[a["experiment"]][re.sub(r"-r\d+$", "", a["variant"])].append(a)
    return groups


def _natural(text: str) -> list[Any]:
    """Sort key that orders numbers inside names by value (nt2000 before nt15000)."""
    return [int(part) if part.isdigit() else part for part in re.split(r"(\d+)", text)]


def _pl(number: str) -> str:
    """Decimal comma, as in the rest of the Polish report."""
    return number.replace(".", ",")


def _stat(values: list[float]) -> str:
    """Mean of the repetitions, with the range when they differ."""
    if not values:
        return "–"
    mean = statistics.mean(values)
    text = f"{mean:.4g}".replace(".", ",")
    if min(values) != max(values):
        text += f" [{min(values):.4g}–{max(values):.4g}]".replace(".", ",")
    return text


def _col(runs: list[dict[str, Any]], get: Callable[[dict[str, Any]], float | None]) -> str:
    values = [v for v in (get(a) for a in runs) if v is not None]
    return _stat([float(v) for v in values])


def _table(header: list[str], rows: list[list[str]]) -> str:
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(r) + " |" for r in rows]
    return "\n".join(lines) + "\n"


def _excess(a: dict[str, Any], s: str) -> float | None:
    e = a["excess"].get(s)
    return None if e is None else max(0, e["max_in_window"] - a["params"]["limit"])


def _ms(us: float | None) -> float | None:
    return None if us is None else us / 1000


def _e0(runs: dict[str, list[dict[str, Any]]], md: list[str]) -> None:
    import json

    a = runs["slots"][-1]
    run = json.loads((Path("results") / a["run_id"] / "run.json").read_text())
    e0 = run["params"]["e0"]
    md.append("## E0. Podział kluczy na shardy\n")
    rows = [[n, str(c)] for n, c in sorted(e0["clients_per_node"].items())]
    md.append(_table(["primary", "klientów z 10 000"], rows))
    rows = [[f"`{k}`", str(v["slot"]), v["node"]] for k, v in e0["spec_keys"].items()]
    md.append("\n" + _table(["klucz", "slot", "węzeł"], rows))
    tags = ", ".join(f"`{k}` → {v}" for k, v in e0["hash_tag_slots"].items())
    md.append(f"\nHash tag: {tags}. MGET kluczy dwóch klientów: `{e0['mget_two_clients']}`.\n")


def _e1(runs: dict[str, list[dict[str, Any]]], md: list[str]) -> None:
    md.append("## E1. Równoczesne żądania jednego klienta (L = 100)\n")
    rows, bars = [], defaultdict(dict)
    for variant, rs in sorted(runs.items(), key=lambda kv: (int(kv[0].split("-b")[1]), kv[0])):
        s, b = variant.split("-b")
        allowed = [a["hot"][s]["decisions"].get("allow", 0) for a in rs]
        bars[s][int(b)] = statistics.mean(allowed)
        p99 = _col(rs, lambda a, s=s: _ms(a["latency"][s]["p99_us"]))
        rows.append([s, b, str(len(rs)), _stat([float(x) for x in allowed]), p99])
    md.append(_table(["strategia", "B", "przebiegi", "wpuszczone", "p99 decyzji [ms]"], rows))
    fig, ax = plt.subplots(figsize=(6, 3.5))
    sizes = sorted({b for v in bars.values() for b in v})
    width = 0.8 / max(1, len(bars))
    for i, (s, values) in enumerate(sorted(bars.items(), key=lambda kv: STRATEGIES.index(kv[0]))):
        xs = [j + i * width for j in range(len(sizes))]
        ax.bar(xs, [values.get(b, 0) for b in sizes], width, label=s)
    ax.axhline(100, color="black", linestyle="--", linewidth=1, label="limit L")
    ax.set_xticks(
        [j + width * (len(bars) - 1) / 2 for j in range(len(sizes))], [str(b) for b in sizes]
    )
    ax.set_xlabel("liczba równoczesnych żądań B")
    ax.set_ylabel("wpuszczone")
    ax.legend()
    _save(fig, "e1.png", md)


def _e2(runs: dict[str, list[dict[str, Any]]], md: list[str]) -> None:
    md.append("## E2. Skalowanie (N = 10 000 klientów, 3 instancje)\n")
    for series, title in (
        ("A", "pełny Valkey"),
        ("B", "Valkey ograniczony do 0,2 rdzenia na węzeł"),
    ):
        lines: dict[str, list[tuple[int, float, float | None]]] = defaultdict(list)
        rows = []
        for variant, rs in runs.items():
            parts = variant.split("-")
            if parts[0] != series:
                continue
            mode, s, k = parts[1], parts[2], int(parts[3][:-1])
            a = rs[-1]
            p99 = a["client"]["p99_ms"]
            lines[f"{mode} {s}"].append((k, a["decided_per_s"] / 1000, p99))
            dropped = a["client"]["dropped_iterations"]
            p50 = a["client"]["p50_ms"]
            rate = a["decided_per_s"] / 1000
            cells = [_pl(f"{rate:.1f}"), _pl(f"{p50:.2f}"), _pl(f"{p99:.1f}"), str(int(dropped))]
            rows.append([mode, s, str(k), *cells])
        if not rows:
            continue
        rows.sort(key=lambda r: (r[0], r[1], int(r[2])))
        md.append(f"### Seria {series}: {title}\n")
        header = ["tryb", "strategia", "zadane [tys./s]", "osiągnięte [tys./s]",
                  "p50 odp. [ms]", "p99 odp. [ms]", "niewysłane"]  # fmt: skip
        md.append(_table(header, rows))
        fig, (left, right) = plt.subplots(1, 2, figsize=(10, 3.8))
        for label, points in sorted(lines.items()):
            points.sort()
            left.plot([p[0] for p in points], [p[1] for p in points], marker="o", label=label)
            right.plot([p[0] for p in points], [p[2] for p in points], marker="o", label=label)
        top = max(p[0] for ps in lines.values() for p in ps)
        left.plot([0, top], [0, top], color="grey", linestyle=":", linewidth=1)
        left.set_xlabel("zadane tempo [tys. żądań/s]")
        left.set_ylabel("osiągnięte [tys. decyzji/s]")
        right.set_xlabel("zadane tempo [tys. żądań/s]")
        right.set_ylabel("p99 odpowiedzi [ms]")
        right.set_yscale("log")
        left.legend(fontsize=8)
        _save(fig, f"e2{series.lower()}.png", md)


def _failure(name: str, title: str, runs: dict[str, list[dict[str, Any]]], md: list[str]) -> None:
    md.append(f"## {name}. {title}\n")
    rows = []
    for variant, rs in sorted(runs.items(), key=lambda kv: _natural(kv[0])):
        for s in ("fixed", "sliding"):
            if not any(s in a["hot"] for a in rs):
                continue
            rows.append([
                variant, s, str(len(rs)),
                _col(rs, lambda a, s=s: a["hot"].get(s, {}).get("decisions", {}).get("allow", 0)),
                _col(rs, lambda a, s=s: _excess(a, s)),
                _col(rs, lambda a, s=s: a["hot"].get(s, {}).get("fails", 0)),
                _col(rs, lambda a, s=s: a["hot"].get(s, {}).get("unavailable_s")),
            ])  # fmt: skip
    header = ["wariant", "strategia", "przebiegi", "wpuszczone (gorący)", "ponad limit",
              "decyzje bez Valkey", "niedostępność [s]"]  # fmt: skip
    md.append(_table(header, rows))
    shards = []
    for variant, rs in sorted(runs.items(), key=lambda kv: _natural(kv[0])):
        a = rs[-1]
        for node, kinds in sorted(a["by_shard"].items()):
            fails = sum(v for k, v in kinds.items() if k.startswith("fail"))
            shards.append([variant, node, str(sum(kinds.values())), str(fails)])
    md.append(
        "\nWszystkie decyzje według shardu (właściciel slotu na starcie, ostatni przebieg):\n\n"
    )
    md.append(_table(["wariant", "primary", "decyzje", "w tym bez Valkey"], shards))


def _timeline(a: dict[str, Any], name: str, md: list[str], title: str) -> None:
    import json

    run = json.loads((Path("results") / a["run_id"] / "run.json").read_text())
    fig, ax = plt.subplots(figsize=(8, 3.5))
    series = a["timeline"].get("hot-sliding", {})
    secs = sorted(int(s) for s in series)
    for kind, color in (("allow", "tab:green"), ("deny", "tab:blue"), ("fail_open", "tab:orange"),
                        ("fail_closed", "tab:red")):  # fmt: skip
        values = [series[str(s)].get(kind, 0) for s in secs]
        if any(values):
            ax.step(secs, values, where="post", label=kind, color=color)
    t0 = a["t0_ms"]
    for mark, at in run["marks"].items():
        if mark not in ("load_start", "load_end"):
            ax.axvline((at - t0) / 1000, color="black", linestyle="--", linewidth=1)
            ax.text((at - t0) / 1000, ax.get_ylim()[1] * 0.9, f" {mark}", fontsize=8)
    ax.set_xlabel("czas [s]")
    ax.set_ylabel("decyzje gorącego klienta / s")
    ax.set_title(title, fontsize=10)
    ax.legend(fontsize=8)
    _save(fig, name, md)


def _e6(runs: dict[str, list[dict[str, Any]]], md: list[str]) -> None:
    md.append("## E6. Wolny węzeł: opóźnienie sieci na jednym primary przez 15 s\n")
    rows = []
    for variant, rs in sorted(runs.items(), key=lambda kv: int(kv[0][1:])):
        a = rs[-1]
        import json

        slow = json.loads((Path("results") / a["run_id"] / "run.json").read_text())["params"][
            "slow_node"
        ]
        for node, lat in sorted(a["shard_latency_during_fault"].items()):
            fails = sum(v for k, v in a["by_shard"].get(node, {}).items() if k.startswith("fail"))
            rows.append([variant[1:], node + (" (wolny)" if node == slow else ""),
                         _pl(f"{_ms(lat['p50_us']) or 0:.2f}"),
                         _pl(f"{_ms(lat['p99_us']) or 0:.1f}"),
                         str(fails)])  # fmt: skip
    header = ["opóźnienie [ms]", "primary", "p50 decyzji [ms]", "p99 decyzji [ms]", "fail_open"]
    md.append(_table(header, rows))


def _save(fig: Any, name: str, md: list[str]) -> None:
    fig.tight_layout()
    fig.savefig(OUT / name, dpi=130)
    plt.close(fig)
    md.append(f"\n![{name}]({name})\n")


def write_report() -> None:
    """Write docs/wyniki/README.md and the plots."""
    OUT.mkdir(parents=True, exist_ok=True)
    groups = _groups()
    md = [
        "# Wyniki eksperymentów\n",
        "Wygenerowane poleceniem `uv run python -m srpr.experiments report` z przebiegów w "
        "`results/` (środowisko lokalne, jeden host). Liczby z kilku powtórzeń: średnia "
        "i [zakres]. „Ponad limit” = największa liczba wpuszczeń jednego klienta w jednym oknie "
        "minus L, liczona według semantyki strategii na czasie serwera Valkey. „Decyzje bez "
        "Valkey” = fail_open albo fail_closed.\n",
    ]
    if "E0" in groups:
        _e0(groups["E0"], md)
    if "E1" in groups:
        _e1(groups["E1"], md)
    if "E2" in groups:
        _e2(groups["E2"], md)
    if "E3" in groups:
        _failure(
            "E3", "Awaria węzła: kill primary gorącego klienta (L/W 100/10 s)", groups["E3"], md
        )
        a = groups["E3"].get("nt5000-open", [None])[-1]
        if a:
            _timeline(a, "e3.png", md, "E3, NODE_TIMEOUT 5000, fail-open, strategia sliding")
    if "E4" in groups:
        title = "Utrata zapisów: opóźniona replikacja (D ms) i kill primary (L/W 1000/60 s)"
        _failure("E4", title, groups["E4"], md)
    if "E5" in groups:
        title = "Partycja: primary odcięty od klastra na 20 s (L/W 1000/60 s)"
        _failure("E5", title, groups["E5"], md)
        a = groups["E5"].get("mr0-closed", [None])[-1]
        if a:
            _timeline(a, "e5.png", md, "E5, min-replicas-to-write 0, fail-closed, sliding")
    if "E6" in groups:
        _e6(groups["E6"], md)
    (OUT / "README.md").write_text("\n".join(md))
    print(f"written {OUT / 'README.md'}")
