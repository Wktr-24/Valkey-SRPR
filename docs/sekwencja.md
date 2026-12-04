# Diagramy sekwencji

Cztery sytuacje: zwykłe żądanie, ten sam klient na dwóch instancjach, przekierowanie `MOVED`
i awaria primary.

## 1. Zwykłe żądanie

Każde żądanie to jedna decyzja limitera i jedno wywołanie `FCALL` na primary, który trzyma slot
klienta. Funkcja w Valkey sprawdza i aktualizuje licznik atomowo.

```mermaid
sequenceDiagram
    participant K as Klient (k6)
    participant A as Instancja app-1
    participant P as Primary slotu klienta

    K->>A: GET /limited/fixed (X-Client-Id: alice)
    A->>A: nowy request_id, slot klienta
    A->>P: FCALL rl_fixed rl:{alice}:fw (limit, okno)
    P->>P: TIME, sprawdzenie i aktualizacja licznika
    P-->>A: allowed, count, reset_ms, server_time_ms
    A->>A: wpis do logu decyzji
    alt w limicie
        A-->>K: 200 + X-RateLimit-*
    else limit przekroczony
        A-->>K: 429 + Retry-After
    end
```

## 2. Ten sam klient na dwóch instancjach

Instancje nie trzymają żadnego stanu. Licznik klienta jest w jednym kluczu w Valkey, więc limit
jest wspólny dla wszystkich instancji.

```mermaid
sequenceDiagram
    participant K as Klient (k6)
    participant A1 as app-1
    participant A2 as app-2
    participant P as Primary slotu klienta

    K->>A1: żądanie 100 (alice)
    A1->>P: FCALL rl_fixed rl:{alice}:fw
    P-->>A1: allowed=1, count=100
    A1-->>K: 200
    K->>A2: żądanie 101 (alice)
    A2->>P: FCALL rl_fixed rl:{alice}:fw
    P-->>A2: allowed=0, count=100
    A2-->>K: 429
```

## 3. Przekierowanie MOVED

Klient valkey-glide trzyma mapę slotów. Gdy slot zmienił właściciela, stary węzeł odpowiada
`MOVED`. Klient sam ponawia polecenie na nowym węźle (serwer niczego nie wykonał) i odświeża mapę
slotów. Aplikacja tego nie widzi.

```mermaid
sequenceDiagram
    participant A as Instancja
    participant G as Klient valkey-glide
    participant S as Stary właściciel slotu
    participant N as Nowy właściciel slotu

    A->>G: fcall(rl_sliding, rl:{alice}:sw)
    G->>S: FCALL (według starej mapy)
    S-->>G: MOVED slot N
    G->>N: FCALL
    N-->>G: wynik
    G->>G: odświeżenie mapy slotów
    G-->>A: wynik
```

## 4. Awaria primary i failover

Primary z licznikiem klienta pada. Do czasu przejęcia przez replikę wywołania kończą się
timeoutem (500 ms) albo błędem połączenia. Aplikacja nie ponawia, tylko stosuje `FAIL_MODE`.
Po `cluster-node-timeout` (lokalnie 5 s) replika zostaje nowym primary, a klient znajduje ją przy
okresowym sprawdzeniu topologii (co 1 s).

```mermaid
sequenceDiagram
    participant K as Klient (k6)
    participant A as Instancja
    participant P as Stary primary
    participant R as Replika

    Note over P: kill
    K->>A: GET /limited/sliding
    A->>P: FCALL
    Note over A: timeout lub błąd połączenia
    alt FAIL_MODE=open
        A-->>K: 200 + X-RateLimit-Degraded: fail-open
    else FAIL_MODE=closed
        A-->>K: 503
    end
    Note over R: po cluster-node-timeout wybór, replika zostaje primary
    A->>R: sprawdzenie topologii, nowa mapa slotów
    K->>A: GET /limited/sliding
    A->>R: FCALL
    R-->>A: wynik
    A-->>K: 200 albo 429
```

Zapis, który primary przyjął, ale nie zdążył wysłać do repliki, przepada przy failoverze.
Licznik po przejęciu może więc być mniejszy niż przed awarią.
