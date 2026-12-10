# Użyte biblioteki i narzędzia

```mermaid
flowchart LR
    K6[k6] -->|HTTP| AIO[aiohttp]
    AIO --> APP[Aplikacja srpr.app]
    APP --> GL[valkey-glide]
    GL -->|FCALL| FN[Valkey Functions]
```

## aiohttp

Biblioteka do pisania serwerów HTTP w Pythonie. Jeden proces obsługuje wiele żądań naraz: gdy
czeka na odpowiedź z Valkey, zajmuje się kolejnymi. Z niej korzysta nasza aplikacja
(`src/srpr/app.py`): endpointy `/limited/{strategia}`, `/healthz` i `/readyz`.

## valkey-glide

Oficjalny klient Valkey dla Pythona (`src/srpr/store.py`). Sam wylicza slot klucza, wysyła
polecenie do właściwego węzła, obsługuje `MOVED` i co sekundę sprawdza, czy zmieniła się
topologia klastra. Dzięki temu po awarii sam znajduje nowego primary.

Wybraliśmy go zamiast valkey-py po testach z zabijaniem węzłów. valkey-py przy każdym wywołaniu
pytał dodatkowo jeden stały węzeł. Gdy ten węzeł padł, przestawało działać wszystko, a ponowienia
liczyły część żądań podwójnie. valkey-glide wracał do pracy w ułamku sekundy po przejęciu przez
replikę.

## Valkey Functions

Pozwalają zapisać w Valkey funkcję w języku Lua i wywołać ją poleceniem `FCALL`. Valkey wykonuje
polecenia po kolei, więc funkcja jest atomowa: nic nie wejdzie między odczyt a zapis licznika.
Nasze funkcje to `rl_fixed` i `rl_sliding` (`src/srpr/limiter/ratelimit.lua`). Czas biorą
z serwera Valkey.

Każda instancja przy starcie wgrywa funkcje na wszystkie węzły primary. Repliki dostają je razem
z danymi, więc po awarii nowy primary już je ma.

## k6

Generator ruchu. Wysyła stałą liczbę żądań na sekundę, niezależnie od tego, jak szybko
przychodzą odpowiedzi, i mierzy czasy odpowiedzi. Uruchamiamy go w kontenerze w tej samej sieci
co aplikacja (`src/srpr/experiments/load.js`).
