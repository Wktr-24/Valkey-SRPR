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

- **k6** wysyła żądania po kolei do trzech instancji aplikacji.
- **app-1, app-2, app-3** (Python, aiohttp) nie przechowują stanu. O każdą decyzję pytają Valkey.
- **Valkey Cluster** ma 3 shardy, każdy z węzłem primary i repliką. Klucze jednego klienta mają
  wspólny hash tag (`rl:{alice}:fw`), więc leżą na jednym shardzie.
- **Log decyzji**: każda instancja zapisuje każdą decyzję do pliku JSONL w `results/`. Z tych
  plików liczymy wyniki.
- **srpr.faults** wywołuje awarie: zabija, odcina i spowalnia węzły.

Całość działa lokalnie w Docker Compose (`infra/local/compose.yaml`):

| Usługa | Adres | Rola |
|---|---|---|
| `valkey-1`…`valkey-6` | 172.25.0.11–16 | węzły klastra |
| `valkey-standalone` | 172.25.0.20 | pojedynczy węzeł do porównania z klastrem |
| `app-1`…`app-3` | 172.25.0.31–33 | instancje aplikacji, porty 8081–8083 |
| `net-1`…`net-6` | sieć węzła | pomocnicze kontenery do symulowania awarii sieci |
| `cluster-init` | | jednorazowo tworzy klaster |
