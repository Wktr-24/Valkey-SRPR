# Distributed Rate Limiter with Valkey

Projekt z przedmiotu *Distributed Systems and Parallel Processing*.

Trzy instancje aplikacji HTTP (Python, aiohttp) ograniczają liczbę żądań klientów, np. do 100
żądań w ciągu 10 s. Licznik każdego klienta jest przechowywany w klastrze Valkey, więc limit
jest wspólny dla wszystkich instancji. Decyzję podejmuje funkcja Lua wykonywana w Valkey, dzięki
czemu jest atomowa. Porównujemy ją z naiwną wersją `GET`/`SET` i sprawdzamy, jak system zachowuje
się przy awariach węzłów, partycji sieci i rosnącym obciążeniu.

## Dokumentacja

- [Diagramy sekwencji](docs/sekwencja.md)
- [Architektura](docs/architektura.md)
- [Funkcjonalności](docs/funkcjonalnosci.md)
- [Przyrosty](docs/przyrosty.md)
- [Użyte biblioteki](docs/biblioteki.md)
- [Wyniki eksperymentów](docs/wyniki/README.md)

## Wymagania

- [uv](https://docs.astral.sh/uv/) (instaluje Pythona 3.13 i zależności)
- Docker z Docker Compose

## Uruchomienie

Z katalogu głównego repozytorium:

```sh
mkdir -p results
docker compose -f infra/local/compose.yaml up -d --build --wait
```

Polecenie uruchamia klaster Valkey 9.2 (6 węzłów: 3 primary i 3 repliki) oraz trzy instancje
aplikacji dostępne pod `localhost:8081`, `8082` i `8083`. Logi decyzji trafiają do `results/`.

Zatrzymanie i usunięcie danych:

```sh
docker compose -f infra/local/compose.yaml --profile standalone down -v
```

## Użycie

```sh
curl -s localhost:8081/readyz
curl -i -H 'X-Client-Id: alice' localhost:8081/limited/sliding
```

Ten sam klient wysyła 120 żądań po kolei do trzech instancji. Przy limicie 100 dostaje
100 odpowiedzi 200 i 20 odpowiedzi 429:

```sh
for i in $(seq 1 120); do
  curl -s -o /dev/null -w '%{http_code}\n' -H 'X-Client-Id: bob' "localhost:808$((i % 3 + 1))/limited/fixed"
done | sort | uniq -c
```

| Endpoint | Opis |
|---|---|
| `GET /limited/{strategia}` | jedna decyzja limitera dla klienta z nagłówka `X-Client-Id` |
| `GET /healthz` | czy proces działa |
| `GET /readyz` | czy klaster jest sprawny i funkcje Lua są załadowane |

Kody odpowiedzi: 200 (wpuszczone), 429 (limit przekroczony), 503 (Valkey niedostępny przy
`FAIL_MODE=closed`), 400 (brak lub błędny `X-Client-Id`), 404 (nieznana strategia).

## Strategie

| Strategia | Działanie | Klucz w Valkey |
|---|---|---|
| `fixed` | licznik z TTL; okno zaczyna się przy pierwszym wpuszczonym żądaniu | `rl:{klient}:fw` |
| `sliding` | sorted set czasów wpuszczeń; w każdym oknie W najwyżej L żądań | `rl:{klient}:sw` |
| `naive` | `GET`, porównanie w Pythonie, `SET`; celowo nieatomowa, do porównania | `rl:{klient}:naive` |

`fixed` i `sliding` to funkcje Lua w [`src/srpr/limiter/ratelimit.lua`](src/srpr/limiter/ratelimit.lua),
wywoływane jednym poleceniem `FCALL`. Czas pochodzi z serwera Valkey. Nawiasy klamrowe w kluczu
(hash tag) sprawiają, że wszystkie klucze klienta są w tym samym slocie klastra.

## Konfiguracja

Najważniejsze zmienne środowiskowe, podawane przy `docker compose up`:

| Zmienna | Domyślnie | Opis |
|---|---|---|
| `RL_LIMIT` | 100 | limit L |
| `RL_WINDOW_MS` | 10000 | okno W w ms |
| `FAIL_MODE` | `open` | gdy Valkey nie odpowiada: `open` wpuszcza (200), `closed` odrzuca (503) |
| `NODE_TIMEOUT` | 5000 | `cluster-node-timeout` węzłów Valkey w ms |
| `RUN_ID` | `local` | nazwa katalogu z logami w `results/` |
| `LOG_LEVEL` | `INFO` | poziom logów diagnostycznych aplikacji (`DEBUG`, `INFO`, `WARNING`, `ERROR`) |

Przykład: `FAIL_MODE=closed docker compose -f infra/local/compose.yaml up -d --wait`.

Każda instancja zapisuje dwa rodzaje logów: log decyzji (jeden wiersz JSON na żądanie) w
`results/<RUN_ID>/decisions/` oraz log diagnostyczny, widoczny przez
`docker compose -f infra/local/compose.yaml logs app-1`.

Wariant z pojedynczym węzłem Valkey zamiast klastra (do porównania wydajności):

```sh
VALKEY_MODE=standalone VALKEY_NODES=172.25.0.20:6379 \
  docker compose -f infra/local/compose.yaml --profile standalone up -d --wait
```

## Wstrzykiwanie awarii

Moduł `srpr.faults` zabija, opóźnia i odcina węzły lokalnego klastra:

```sh
uv run python -m srpr.faults node-for alice        # węzeł z licznikiem klienta
uv run python -m srpr.faults kill valkey-2
uv run python -m srpr.faults topology              # po ok. 7 s replika przejmuje sloty
uv run python -m srpr.faults start valkey-2
uv run python -m srpr.faults partition valkey-1 --from-cluster
uv run python -m srpr.faults heal valkey-1
```

## Eksperymenty

```sh
mkdir -p results
uv run python -m srpr.experiments run e0 e1 e3 e4 e5 e6   # ok. 40 min
uv run python -m srpr.experiments run e2a e2b             # ok. 10 min
uv run python -m srpr.experiments report                  # tabele i wykresy w docs/wyniki/
```

| Eksperyment | Co sprawdza |
|---|---|
| E0 | rozkład kluczy klientów na sloty i węzły |
| E1 | 200, 500 i 1000 równoczesnych żądań jednego klienta: naive, fixed, sliding |
| E2 | przepustowość jednego węzła Valkey i klastra przy rosnącym ruchu |
| E3 | awaria primary: czas niedostępności dla różnych `cluster-node-timeout` |
| E4 | utrata zapisów przy failoverze z opóźnioną replikacją |
| E5 | partycja sieci: primary odcięty od klastra na 20 s |
| E6 | wolny węzeł: opóźnienie sieci na jednym primary |

Każdy przebieg zapisuje parametry, logi i wyniki w `results/<run_id>/`. Wyniki są opisane
w [docs/wyniki/README.md](docs/wyniki/README.md).

## Demo

```sh
scripts/demo.sh
```

Skrypt pokazuje krok po kroku wspólny limit na trzech instancjach, awarię primary z licznikiem
klienta i przejęcie jego slotów przez replikę.

## Testy

```sh
uv sync
uv run ruff check . && uv run ruff format --check . && uv run pyright
uv run pytest
```

Testy integracyjne wymagają działającego Valkey i bez niego są pomijane:

```sh
docker run -d --name valkey-test -p 127.0.0.1:6380:6379 valkey/valkey:9.2.0
VALKEY_HOST=127.0.0.1 VALKEY_PORT=6380 uv run pytest tests/integration
docker rm -f valkey-test
```

## Struktura repozytorium

```
src/srpr/app.py           aplikacja HTTP
src/srpr/limiter/         strategie i funkcje Lua
src/srpr/store.py         dostęp do Valkey (valkey-glide)
src/srpr/faults/          wstrzykiwanie awarii
src/srpr/experiments/     eksperymenty i raport wyników
infra/local/              Docker Compose i konfiguracja Valkey
scripts/demo.sh           demo
tests/                    testy
docs/                     dokumentacja i wyniki
```
