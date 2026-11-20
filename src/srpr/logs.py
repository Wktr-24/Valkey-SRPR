"""Diagnostic logging (separate from the decision log).

INFO logs startup, shutdown and configuration; DEBUG adds aiohttp access lines, per-request
limiter errors and GLIDE core warnings. Every decision is in the decision log anyway.
"""

import logging
import sys

from glide import Logger as GlideLogger
from glide import LogLevel as GlideLogLevel

# The GLIDE core logs on its own (not through ``logging``). Its warnings (timeout watchdog,
# MOVED during failover) come in hundreds per failure, so they are shown only when debugging.
_GLIDE_LEVELS = {"DEBUG": GlideLogLevel.WARN}


def setup_logging(level: str) -> None:
    """Configure the root logger and the GLIDE core logger for LOG_LEVEL ``level``."""
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stderr,
        force=True,
    )
    GlideLogger.set_logger_config(_GLIDE_LEVELS.get(level, GlideLogLevel.ERROR))
