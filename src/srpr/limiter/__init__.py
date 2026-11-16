"""Rate limiter core types shared by the application and all strategies.

The application only knows this interface: it calls ``Strategy.decide``, applies
``FAIL_MODE`` when a strategy raises ``LimiterUnavailable`` and writes the decision log.
"""

from dataclasses import dataclass
from typing import Literal, Protocol

# Error categories written to the decision log (field ``error_type``).
type ErrorType = Literal["timeout", "connection", "recovery", "closing", "server", "other"]


@dataclass(frozen=True, slots=True)
class Decision:
    """Outcome of one rate limiting decision made by a strategy."""

    allowed: bool
    count: int  # requests in the window after the decision
    limit: int
    remaining: int
    reset_ms: int  # ms until a slot frees up / the window ends
    server_time_ms: int | None  # Valkey TIME; None for the naive strategy


class LimiterUnavailable(Exception):
    """The strategy could not reach a decision (Valkey unavailable or returned an error).

    The outcome is unknown: after a timeout the write may still have been executed
    by the server, so the application must not retry.
    """

    def __init__(self, error_type: ErrorType, message: str) -> None:
        super().__init__(f"{error_type}: {message}")
        self.error_type: ErrorType = error_type
        self.message = message


class Strategy(Protocol):
    """A rate limiting algorithm selected per request by name (``GET /limited/{name}``)."""

    name: str

    async def decide(self, client_id: str, request_id: str) -> Decision:
        """Decide one request of ``client_id``; ``request_id`` is unique per HTTP request.

        Raises:
            LimiterUnavailable: the decision could not be made.
        """
        ...
