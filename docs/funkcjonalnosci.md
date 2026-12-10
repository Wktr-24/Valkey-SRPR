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

## Co działa

- Trzy instancje aplikacji pilnują wspólnego limitu, np. 100 żądań w 10 s na klienta.
- Klaster Valkey (3 primary i 3 repliki) uruchamiany jednym poleceniem.
- Strategie `fixed` i `sliding` jako funkcje Lua wykonywane atomowo w Valkey.
- Strategia `naive` (`GET` i `SET` z aplikacji) do porównania.
- Przy awarii Valkey: `FAIL_MODE=open` wpuszcza (200), `FAIL_MODE=closed` odrzuca (503).
- Log każdej decyzji i moduł do wywoływania awarii.
- Pomiary: przepustowość, czas decyzji, żądania ponad limit, czas niedostępności po awarii.

## Eksperymenty

| Eksperyment | Co sprawdzamy |
|---|---|
| Partycjonowanie | jak klucze klientów rozkładają się na shardy |
| Współbieżność | setki żądań jednego klienta naraz: naive i wersje atomowe |
| Skalowanie | jeden węzeł Valkey i klaster przy rosnącym ruchu |
| Awaria węzła | ile trwa przerwa po zabiciu primary |
| Utrata zapisu | czy po przejęciu przez replikę licznik jest aktualny |
| Partycja sieci | co się dzieje, gdy primary straci kontakt z klastrem |
| Wolny węzeł | opóźnienie sieci na jednym primary |

## Demo

1. Uruchamiamy klaster i trzy instancje.
2. Jeden klient wysyła 120 żądań po kolei do trzech instancji: 100 razy 200, 20 razy 429.
3. Zabijamy primary z licznikiem klienta. Przez kilka sekund działa tryb awaryjny, potem replika
   przejmuje i limit znowu działa.
