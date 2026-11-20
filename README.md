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

## Lokalny klaster Valkey

`infra/local/compose.yaml` (projekt Compose `rl`, sieć `rl` 172.25.0.0/24) uruchamia klaster
Valkey 9.2 z 6 węzłów (3 primary + 3 repliki), kontenery pomocnicze do wstrzykiwania awarii
i jednorazowy `cluster-init`. Żaden port nie jest wystawiony na hosta. Trwałość zapewnia tylko AOF
z `appendfsync everysec`, snapshoty RDB są wyłączone (`save ""`).

| Usługa | Kontener | Adres | Rola |
|---|---|---|---|
| `valkey-1`…`valkey-6` | `rl-valkey-1`…`6` | 172.25.0.11–16 | węzły klastra; AOF i `nodes.conf` w wolumenach `rl_valkey-N-data` |
| `net-1`…`net-6` | `rl-net-1`…`6` | sieć węzła N | `nicolaka/netshoot` z `NET_ADMIN`: iptables i tc działają na interfejsie węzła |
| `cluster-init` | `rl-cluster-init` | dynamiczny (172.25.0.128/25) | zakłada klaster, jeśli go nie ma, i czeka na stabilność |
| `valkey-standalone` | `rl-valkey-standalone` | 172.25.0.20 | pojedynczy węzeł bez klastra (profil `standalone`) |

Uruchomienie i sprawdzenie (z katalogu głównego repozytorium):

```sh
docker compose -f infra/local/compose.yaml up -d
docker compose -f infra/local/compose.yaml wait cluster-init   # czeka na koniec, podaje kod wyjścia
docker compose -f infra/local/compose.yaml logs cluster-init
docker exec rl-valkey-1 valkey-cli cluster nodes
```

`cluster-init` kończy się kodem 0, gdy przez co najmniej 5 s na każdym węźle jest `cluster_state:ok`,
16384 obsłużone sloty i komplet 6 węzłów w `CLUSTER NODES`. Żaden węzeł nie może mieć flagi `fail`,
`fail?`, `handshake` ani `noaddr`, a wszystkie połączenia muszą działać. Każda replika musi mieć
`master_link_status:up` i offset replikacji nie mniejszy niż offset swojego primary, odczytany tuż
przed nią. Ten warunek jest spełniony także przy ruchu zapisów. Pozostałe kody: 1 — brak
`CLUSTER_NODES`, 2 — węzeł nie odpowiada na PING, 3 — część węzłów należy do klastra, a część jest
pusta (pomaga `down -v`), 4 — nieudane `--cluster create`, 5 — brak stabilności w ciągu 120 s.
Ponowne `up -d` nie zmienia istniejącego klastra: `cluster-init` tylko czeka na jego stabilność.
Samo sprawdzenie stabilności, np. przed wstrzyknięciem awarii, można uruchomić ręcznie:
`docker compose -f infra/local/compose.yaml run --rm --no-deps cluster-init`. Opcja `--no-deps` jest
potrzebna, bo bez niej Compose uruchomi zatrzymane węzły.

Zatrzymanie i czyszczenie:

```sh
docker compose -f infra/local/compose.yaml --profile standalone stop     # dane zostają
docker compose -f infra/local/compose.yaml --profile standalone down -v  # kontenery, sieć i wolumeny
```

Po `down -v` następne `up` tworzy nowy klaster od zera. Opcja `--profile standalone` nie szkodzi,
gdy węzeł standalone nie był uruchomiony. Jeśli był, bez niej zostają jego kontener, wolumen i sieć `rl`.

Parametry eksperymentów (zmienne środowiskowe przy `up`):

| Zmienna | Domyślnie | Opcja `valkey-server` |
|---|---|---|
| `NODE_TIMEOUT` | 5000 | `--cluster-node-timeout` (ms) |
| `APPENDFSYNC` | everysec | `--appendfsync` (także węzeł standalone) |
| `MIN_REPLICAS_TO_WRITE` | 0 | `--min-replicas-to-write` |
| `MIN_REPLICAS_MAX_LAG` | 10 | `--min-replicas-max-lag` (s) |

Parametry trzeba podawać przy **każdym** `up`, także ponownym. Gdy wartość różni się od tej
w działających kontenerach (np. `up` bez zmiennej po `NODE_TIMEOUT=2000 … up`), Compose odtwarza
wszystkie węzły naraz. Klaster i dane zostają, ale przez kilka sekund cały klaster jest niedostępny.
Najprościej trzymać zestaw parametrów w pliku i podawać go przy każdym poleceniu:

```sh
echo NODE_TIMEOUT=2000 > nt2000.env
docker compose -f infra/local/compose.yaml --env-file nt2000.env up -d
```

W serii przebiegów na jednym klastrze szybciej jest zmieniać wartości w biegu poleceniem
`CONFIG SET` na każdym węźle, np. `valkey-cli config set cluster-node-timeout 2000`. Takie zmiany
znikają przy restarcie lub odtworzeniu kontenera.

Węzeł standalone (porównanie z trybem klastra):

```sh
docker compose -f infra/local/compose.yaml --profile standalone up -d --wait valkey-standalone
docker exec rl-valkey-standalone valkey-cli ping
```

Uwaga: kontener `rl-net-N` dzieli przestrzeń sieciową z węzłem `rl-valkey-N`. Każde zatrzymanie
i ponowne uruchomienie węzła tworzy nową przestrzeń sieciową, a `rl-net-N` zostaje w starej i widzi
tylko `lo`. Dotyczy to `docker kill` lub `docker stop` z `docker start`, `docker restart`,
`docker compose restart` oraz `up` po `kill`. Po każdym takim cyklu trzeba wykonać
`docker restart -t 0 rl-net-N`. Reguły iptables i tc znikają razem ze starą przestrzenią sieciową.

## Aplikacja

Każda instancja to jeden proces aiohttp (`python -m srpr.app`) z jednym klientem valkey-glide
(tryb `cluster` albo `standalone`). Aplikacja nie ponawia wywołań Valkey: błąd albo timeout
oznacza decyzję według `FAIL_MODE`. Tak samo traktowany jest nieoczekiwany wyjątek strategii
(w logu decyzji `error_type` = `other`, pełny traceback w logu diagnostycznym na poziomie ERROR).

| Endpoint | Znaczenie |
|---|---|
| `GET /limited/{strategy}` | jedna decyzja limitera; 200 (wpuszczone, też fail-open), 429 (limit, `Retry-After`), 503 (limiter niedostępny przy `FAIL_MODE=closed`), 400 (brak lub zły `X-Client-Id`, za długi `X-Request-Id`), 404 (nieznana strategia) |
| `GET /healthz` | proces żyje (bez kontaktu z Valkey) |
| `GET /readyz` | Valkey odpowiada na PING (200), inaczej 503; nie wykrywa jeszcze martwego shardu ani braku biblioteki Functions |

Nagłówki żądania: `X-Client-Id` (wymagany, znaki `[A-Za-z0-9._-]`, 1–64) i opcjonalny
`X-Request-Id` (najwyżej 128 znaków, dłuższy daje 400 bez rekordu w logu decyzji; trafia tylko
do logu decyzji, limiter go nie używa). Strategie dochodzą w kolejnych zmianach; do tego czasu
każda nazwa strategii zwraca 404.

### Zmienne środowiskowe

| Zmienna | Domyślnie | Znaczenie |
|---|---|---|
| `INSTANCE_ID` | wymagana | nazwa instancji w logach i nagłówku `X-Instance-Id` |
| `VALKEY_MODE` | wymagana | `cluster` albo `standalone` |
| `VALKEY_NODES` | wymagana | adresy startowe `host[:port],…` (port domyślnie 6379) |
| `RL_LIMIT` | wymagana | limit L (≥ 1) |
| `RL_WINDOW_MS` | wymagana | okno W w ms (≥ 2) |
| `FAIL_MODE` | `open` | `open` (wpuść, nagłówek `X-RateLimit-Degraded: fail-open`) albo `closed` (503) |
| `VALKEY_REQUEST_TIMEOUT_MS` | `500` | timeout pojedynczego wywołania Valkey; ten sam limit obowiązuje przy nawiązywaniu połączenia, więc decyzja nie czeka dłużej także przed pierwszym połączeniem |
| `RUN_ID` | `local` | identyfikator przebiegu w logu decyzji |
| `RESULTS_DIR` | `results` (w obrazie `/results`) | katalog wyników; względna ścieżka liczy się od katalogu roboczego |
| `DECISION_LOG_PATH` | `<RESULTS_DIR>/<RUN_ID>/decisions/<INSTANCE_ID>.jsonl` | log decyzji (JSONL, wiersz na żądanie); ustawiona jawnie ma pierwszeństwo przed `RESULTS_DIR` |
| `LOG_LEVEL` | `INFO` | logi diagnostyczne: `DEBUG` (też access log, błędy Valkey i ostrzeżenia klienta GLIDE), `INFO`, `WARNING`, `ERROR`, `CRITICAL`; każdą decyzję i tak zapisuje log decyzji |
| `PORT` | `8080` | port HTTP |

### Log decyzji

Jeden wiersz JSON na każde żądanie, które dotarło do decyzji limitera (odpowiedzi 400 i 404 nie
mają rekordu), jeden plik na instancję i przebieg. Zapis jest buforowany i asynchroniczny: bufor jest
zapisywany do pliku co 0,2 s (`flush_interval_s`). Przy zwykłym zatrzymaniu (SIGTERM,
`docker stop`) trafia do pliku wszystko. Przy SIGKILL można stracić wszystkie rekordy, które czekają
w buforze albo są właśnie zapisywane. Interwał 0,2 s nie ogranicza tej straty, bo gdy zapis na dysk
się przeciąga, nowe rekordy dalej trafiają do bufora (bez limitu). Instancji aplikacji nie należy więc
zatrzymywać przez SIGKILL, jeśli log decyzji ma być kompletny.

Błąd zapisu (np. brak miejsca na dysku, brak uprawnień) kończy proces od razu z kodem 1 i wpisem
CRITICAL w logu diagnostycznym, bez ponawiania: instancja, która odpowiadałaby dalej, gubiąc
rekordy, po cichu psułaby dane eksperymentu.

### Uruchomienie lokalne

```sh
docker run -d --name valkey-dev -p 127.0.0.1:6379:6379 valkey/valkey:9.2.0
INSTANCE_ID=app-1 VALKEY_MODE=standalone VALKEY_NODES=127.0.0.1:6379 \
  RL_LIMIT=100 RL_WINDOW_MS=60000 uv run python -m srpr.app
curl -i localhost:8080/readyz
```

Log decyzji trafia wtedy do `results/local/decisions/app-1.jsonl` względem katalogu roboczego.

### Obraz Dockera

```sh
docker build -t srpr-app .
mkdir -p results
docker run --rm --network host -v "$PWD/results:/results" -e INSTANCE_ID=app-1 \
  -e VALKEY_MODE=standalone -e VALKEY_NODES=127.0.0.1:6379 -e RL_LIMIT=100 \
  -e RL_WINDOW_MS=60000 srpr-app
```

Obraz bazuje na `python:3.13-slim` (nie Alpine: valkey-glide nie ma pakietów dla musl); uv jest
używany tylko przy budowaniu i nie zostaje w obrazie. W obrazie `RESULTS_DIR=/results`, więc log
decyzji trafia do `/results/<RUN_ID>/decisions/<INSTANCE_ID>.jsonl`; katalog `./results`
montuje się jako `/results`. Proces działa jako użytkownik o UID 1000. Montowany katalog musi
istnieć przed startem kontenera (inaczej Docker utworzy go jako root) i być zapisywalny dla tego
użytkownika; pliki logu należą wtedy do użytkownika hosta o UID 1000.

### Testy integracyjne

`tests/integration/` sprawdza mapowanie błędów klienta na prawdziwym serwerze Valkey. Bez
`VALKEY_HOST` testy są pomijane; z `VALKEY_REQUIRED=1` brak `VALKEY_HOST` jest błędem. Wymagają
osobnego, jednorazowego serwera: jeden z testów na chwilę wstrzymuje wszystkich klientów serwera
(`CLIENT PAUSE`).

```sh
docker run -d --name valkey-test -p 127.0.0.1:6380:6379 valkey/valkey:9.2.0
VALKEY_HOST=127.0.0.1 VALKEY_PORT=6380 uv run pytest tests/integration
docker rm -f valkey-test
```
