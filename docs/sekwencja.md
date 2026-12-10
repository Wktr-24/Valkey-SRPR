# Diagramy sekwencji

## 1. Zwykłe żądanie

Instancja wywołuje funkcję Lua (`FCALL`) na węźle primary, który trzyma licznik klienta. Funkcja
sprawdza i zwiększa licznik w jednym kroku. Instancja zapisuje decyzję w logu i odpowiada 200
albo 429.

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

Instancje nie pamiętają nic same. Obie pytają ten sam klucz w Valkey, więc limit jest wspólny.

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

Gdy slot zmienił właściciela, stary węzeł odpowiada `MOVED`. Biblioteka valkey-glide sama wysyła
polecenie do nowego węzła i aktualizuje mapę slotów.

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

## 4. Awaria primary

Do czasu przejęcia przez replikę zapytania kończą się timeoutem (500 ms). Aplikacja nie ponawia
ich, tylko odpowiada według `FAIL_MODE`: `open` wpuszcza, `closed` zwraca 503. Po
`cluster-node-timeout` (5 s) replika zostaje nowym primary.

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

Zapisy, których primary nie zdążył przekazać replice, giną przy przejęciu.
