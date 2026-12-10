# Przyrosty

```mermaid
flowchart LR
    S1[1. Klaster lokalny] --> S2[2. Functions]
    S2 --> S3[3. Aplikacja]
    S3 --> S4[4. Moduł awarii]
    S4 --> S5[5. fixed i sliding]
    S5 --> S6[6. naive]
    S6 --> S7[7. Eksperymenty]
    S7 --> S8[8. Raport i demo]
```

Każdy krok to działająca całość, którą da się sprawdzić.

| Krok | Co działa | Jak sprawdzić |
|---|---|---|
| 1. Klaster lokalny | 6 węzłów Valkey w Docker Compose, klaster zakłada `cluster-init` | `docker compose -f infra/local/compose.yaml up -d --wait`, potem `uv run python -m srpr.faults topology` pokazuje 3 primary i 3 repliki |
| 2. Biblioteka Functions | `rl_fixed` i `rl_sliding` w Lua, atomowo w Valkey | `uv run pytest tests/integration/test_ratelimit_functions.py` z działającym Valkey (README, „Testy”) |
| 3. Aplikacja | HTTP API, log decyzji, klient valkey-glide, `/healthz` i `/readyz` | `curl -s localhost:8081/readyz` zwraca `"ready": true` |
| 4. Moduł awarii | kill, start, partycja, opóźnienie, pauza | `uv run python -m srpr.faults kill valkey-2`, po ok. 7 s `topology` pokazuje nowego primary |
| 5. Strategie fixed i sliding | `/limited/fixed` i `/limited/sliding`, wspólny limit dla instancji | 120 żądań klienta `bob` rozłożonych na porty 8081–8083 daje 100 × 200 i 20 × 429 (README, „Użycie”) |
| 6. Strategia naive | `/limited/naive`: `GET`, porównanie w Pythonie, `SET` | 500 równoczesnych żądań jednego klienta przy limicie 100: naive wpuszcza więcej niż 100, fixed dokładnie 100 |
| 7. Eksperymenty | przebiegi z k6 i awariami, wyniki i wykresy w [`docs/wyniki/`](wyniki/README.md) | `uv run python -m srpr.experiments run e0 e1` i `uv run python -m srpr.experiments report` (README, „Eksperymenty”) |
| 8. Raport i demo | raport i slajdy (poza repozytorium), `scripts/demo.sh` | demo: wspólny limit i kill węzła |

Wszystkie kroki są zrobione.
