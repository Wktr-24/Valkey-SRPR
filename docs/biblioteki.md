# Użyte biblioteki i narzędzia

```mermaid
flowchart LR
    K6[k6] -->|HTTP| AIO[aiohttp]
    AIO --> APP[Aplikacja srpr.app]
    APP --> GL[valkey-glide]
    GL -->|FCALL| FN[Valkey Functions]
```

## aiohttp

Asynchroniczny serwer HTTP dla Pythona (asyncio). Jedna instancja to jeden proces, który obsługuje
wiele żądań naraz w jednej pętli zdarzeń, bez wątków. Korzystamy z routingu
(`/limited/{strategy}`, `/healthz`, `/readyz`) i z `cleanup_ctx`, w którym przy starcie tworzymy
klienta Valkey i otwieramy log decyzji, a przy zamknięciu je zamykamy (`src/srpr/app.py`).

## valkey-glide

Oficjalny klient Valkey (rdzeń w Rust, interfejs w Pythonie). Używamy `GlideClusterClient` dla
klastra i `GlideClient` dla pojedynczego węzła, za cienką warstwą `ValkeyStore`
(`src/srpr/store.py`). Klient:

- sam liczy slot klucza i wysyła polecenie do właściwego primary;
- obsługuje `MOVED` i `ASK`, ponawia tylko błędy, przy których serwer na pewno niczego nie wykonał;
- co 1 s sprawdza topologię klastra, więc po failoverze sam znajduje nowego primary;
- ma limit czasu wywołania (500 ms) i łączy się dopiero przy pierwszym poleceniu (`lazy_connect`).

Dlaczego nie valkey-py: w naszych testach z kill primary valkey-py w trybie klastra przy każdym
`FCALL` pytał dodatkowo jeden stały węzeł (`COMMAND GETKEYS`). Gdy ten węzeł padł, przestawały
działać wywołania do wszystkich shardów i klient nie wracał sam. Do tego domyślne ponowienia
liczyły część żądań podwójnie. valkey-glide wracał 0,02–0,12 s po przejęciu przez replikę i nie
liczył niczego podwójnie.

## Valkey Functions

Funkcje w Lua zapisane w Valkey i wywoływane poleceniem `FCALL`. Funkcja wykonuje się atomowo:
żadne inne polecenie nie wejdzie w środek odczytu, sprawdzenia i zapisu. Dlatego limit jest
poprawny przy wielu instancjach naraz, a decyzja kosztuje jedną rundę sieciową.

Biblioteka `ratelimit` (`src/srpr/limiter/ratelimit.lua`) ma dwie funkcje:

- `rl_fixed`: licznik (`GET`, przy wpuszczeniu `INCR` i przy pierwszym żądaniu `PEXPIRE`);
- `rl_sliding`: sorted set wpuszczonych żądań (`ZCOUNT`, `ZREMRANGEBYSCORE`, `ZADD`).

Obie biorą czas z `TIME` serwera, nie z aplikacji.

Ładowanie (`src/srpr/limiter/functions.py`): każda instancja przy starcie wysyła
`FUNCTION LOAD REPLACE` osobno i równolegle do każdego primary. Listę primary bierze z
`CLUSTER NODES` węzłów z `VALKEY_NODES`. Repliki dostają bibliotekę przez replikację. Gdy
`FCALL` zwróci `Function not found` albo `/readyz` wykryje brak biblioteki, instancja ładuje ją
ponownie w tle.

## k6

Generator obciążenia (Grafana k6), skrypty w JavaScript. Używamy trybu `constant-arrival-rate`:
k6 wysyła zadaną liczbę żądań na sekundę niezależnie od tego, jak szybko przychodzą odpowiedzi.
Dzięki temu wolny serwer nie zaniża obciążenia. W eksperymentach k6 będzie działać w kontenerze
w sieci `rl` i zapisywać podsumowanie oraz log każdego żądania, który połączymy z logiem decyzji
po `X-Request-Id`.
