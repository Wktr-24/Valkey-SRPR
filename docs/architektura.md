# Architektura

```mermaid
flowchart LR
    K6[Generator k6] --> A1[app-1]
    K6 --> A2[app-2]
    K6 --> A3[app-3]

    subgraph C[Valkey Cluster]
        P1[Primary 1] --> R1[Replika 1]
        P2[Primary 2] --> R2[Replika 2]
        P3[Primary 3] --> R3[Replika 3]
    end

    A1 --> C
    A2 --> C
    A3 --> C

    A1 --> L[Log decyzji JSONL]
    A2 --> L
    A3 --> L
    L --> AN[Analiza wyników]

    F[srpr.faults] -. awarie .-> C
```

- **k6** wysyła żądania z identyfikatorem klienta (`X-Client-Id`) po kolei do instancji.
- **Instancje aplikacji** (`srpr.app`, aiohttp) nie trzymają stanu limitera. Każda decyzja to
  jedno `FCALL` funkcji z biblioteki `ratelimit` (`src/srpr/limiter/ratelimit.lua`), a w strategii
  `naive` para `GET` i `SET`.
- **Valkey Cluster**: 3 primary i 3 repliki. Klucze jednego klienta mają wspólny hash tag
  (`rl:{alice}:fw`, `rl:{alice}:sw`), więc trafiają do jednego slotu i jednego shardu.
- **Log decyzji**: każda instancja zapisuje jeden wiersz JSON na decyzję do
  `results/<RUN_ID>/decisions/<instancja>.jsonl`. Z tych plików liczymy poprawność limitu.
- **`srpr.faults`**: zabija, zatrzymuje, opóźnia i odcina węzły klastra. Każde zdarzenie trafia do
  `results/<RUN_ID>/events.jsonl`.

Całość uruchamia `infra/local/compose.yaml` (Docker Compose, sieć `rl` 172.25.0.0/24):

| Usługa | Adres | Rola |
|---|---|---|
| `valkey-1`…`valkey-6` | 172.25.0.11–16 | węzły klastra |
| `net-1`…`net-6` | sieć węzła N | kontenery pomocnicze do `iptables` i `tc` |
| `cluster-init` | dynamiczny | jednorazowo zakłada klaster |
| `valkey-standalone` | 172.25.0.20 | pojedynczy węzeł do porównania z klastrem |
| `app-1`…`app-3` | 172.25.0.31–33 | instancje aplikacji, porty 127.0.0.1:8081–8083 |
