# Distributed Rate Limiter with Valkey

Projekt z przedmiotu *Distributed Systems and Parallel Processing*.

Kilka instancji aplikacji HTTP (Python, aiohttp) współdzieli stan rate limitera w klastrze Valkey.
Projekt obejmuje implementację algorytmów (fixed window, sliding window), porównanie wersji
atomowej z naiwną oraz eksperymenty z awariami i skalowaniem klastra.

## Wymagania

- [uv](https://docs.astral.sh/uv/)
- Docker

## Uruchomienie narzędzi deweloperskich

```sh
uv sync
uv run ruff check .
uv run ruff format --check .
uv run pyright
uv run pytest
```
