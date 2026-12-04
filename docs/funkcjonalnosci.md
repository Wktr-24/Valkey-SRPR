# Funkcjonalności

```mermaid
flowchart LR
    R[Żądanie klienta] --> S{Strategia}
    S --> FX[fixed: licznik z TTL]
    S --> SW[sliding: sorted set]
    S --> NV[naive: GET i SET]
    FX --> D{Decyzja}
    SW --> D
    NV --> D
    D --> OK[200 wpuszczone]
    D --> LIM[429 limit]
    D --> ERR[Valkey niedostępny]
    ERR --> FO[200 fail-open]
    ERR --> FC[503 fail-closed]
```

## Co system umie na końcu projektu

- Trzy instancje aplikacji egzekwują wspólny limit (domyślnie 100 żądań w 10 s), niezależnie od
  tego, która instancja dostała żądanie.
- Klaster Valkey 3 primary + 3 repliki uruchamiany jednym poleceniem `docker compose`.
- Dwie strategie atomowe w Valkey Functions: fixed window i sliding window.
- Strategia naiwna `GET`/`SET` do porównania z wersjami atomowymi.
- Przy awarii Valkey instancja odpowiada według `FAIL_MODE`: 200 z nagłówkiem
  `X-RateLimit-Degraded` (open) albo 503 (closed).
- Log każdej decyzji i moduł wstrzykiwania awarii (kill, partycja, opóźnienie).
- Wyniki pomiarów: przepustowość, latencja decyzji, błędne decyzje, czas powrotu po awarii.

## Eksperymenty

| Eksperyment | Co sprawdzamy |
|---|---|
| Partycjonowanie | jak klucze klientów rozkładają się na sloty i shardy |
| Współbieżne żądania | setki żądań jednego klienta naraz: naive vs atomowe |
| Skalowanie | jeden węzeł Valkey vs klaster przy rosnącym ruchu i liczbie klientów |
| Awaria węzła | kill primary z licznikiem: ile trwa niedostępność, co z żądaniami |
| Utrata zapisu | kill primary zaraz po zapisie: czy po failoverze stan jest aktualny |
| Partycja sieci | odcięcie primary od klastra i stan po ponownym połączeniu |
| Wolny węzeł | opóźnienie sieci jednego primary |

## Demo

1. Klaster i trzy instancje uruchomione lokalnie.
2. Ten sam klient wysyła żądania na zmianę do trzech instancji: po 100 żądaniach przychodzi 429,
   niezależnie od instancji.
3. Kill primary z licznikiem klienta na żywo: żądania przechodzą w trybie fail-open, a po kilku
   sekundach replika przejmuje i decyzje wracają.
