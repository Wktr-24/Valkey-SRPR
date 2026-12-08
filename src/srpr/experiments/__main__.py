"""Run experiments and build the result report.

Examples (from the repository root; the environment is started by the runs)::

    uv run python -m srpr.experiments run e0 e1 e3 e4 e5 e6
    uv run python -m srpr.experiments run e2a e2b
"""

import argparse
import asyncio

from srpr.experiments import scenarios


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m srpr.experiments")
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run", help="run experiments in the given order")
    names = [*scenarios.EXPERIMENTS, "e2a", "e2b"]
    run.add_argument("experiments", nargs="+", choices=names)
    args = parser.parse_args()

    async def run_all() -> None:
        for name in args.experiments:
            if name in ("e2a", "e2b"):
                await scenarios.e2(name[-1].upper())
            else:
                await scenarios.EXPERIMENTS[name]()

    asyncio.run(run_all())


if __name__ == "__main__":
    main()
