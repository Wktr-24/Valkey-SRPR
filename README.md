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
