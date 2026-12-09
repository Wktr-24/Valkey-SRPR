# Distributed Rate Limiter with Valkey

Projekt z przedmiotu *Distributed Systems and Parallel Processing*.

Kilka instancji aplikacji HTTP (Python, aiohttp) współdzieli stan rate limitera w klastrze Valkey.
Projekt obejmuje implementację algorytmów (fixed window, sliding window), porównanie wersji
atomowej z naiwną oraz eksperymenty z awariami i skalowaniem klastra.

## Dokumentacja

- [Diagramy sekwencji](docs/sekwencja.md)
- [Architektura](docs/architektura.md)
- [Funkcjonalności](docs/funkcjonalnosci.md)
- [Przyrosty](docs/przyrosty.md)
- [Użyte biblioteki](docs/biblioteki.md)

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
Valkey 9.2 z 6 węzłów (3 primary + 3 repliki), kontenery pomocnicze do wstrzykiwania awarii,
jednorazowy `cluster-init` i trzy instancje aplikacji (opis w sekcji
[Cały system lokalnie](#cały-system-lokalnie)). Na hosta wystawione są tylko porty aplikacji
(127.0.0.1:8081–8083); węzły Valkey są osiągalne wyłącznie w sieci `rl`. Trwałość zapewnia tylko
AOF z `appendfsync everysec`, snapshoty RDB są wyłączone (`save ""`).

| Usługa | Kontener | Adres | Rola |
|---|---|---|---|
| `valkey-1`…`valkey-6` | `rl-valkey-1`…`6` | 172.25.0.11–16 | węzły klastra; AOF i `nodes.conf` w wolumenach `rl_valkey-N-data` |
| `net-1`…`net-6` | `rl-net-1`…`6` | sieć węzła N | `nicolaka/netshoot` z `NET_ADMIN`: iptables i tc działają na interfejsie węzła |
| `cluster-init` | `rl-cluster-init` | dynamiczny (172.25.0.128/25) | zakłada klaster, jeśli go nie ma, i czeka na stabilność |
| `valkey-standalone` | `rl-valkey-standalone` | 172.25.0.20 | pojedynczy węzeł bez klastra (profil `standalone`) |
| `app-1`…`app-3` | `rl-app-1`…`3` | 172.25.0.31–33 | instancje aplikacji (obraz `rl-app:local` budowany z `Dockerfile`); porty 127.0.0.1:8081–8083 |

Uruchomienie i sprawdzenie (z katalogu głównego repozytorium):

```sh
mkdir -p results                          # log decyzji instancji, zob. „Cały system lokalnie”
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
| `GET /readyz` | gotowość do decyzji (200), inaczej 503 z polami `error_type` i `error`; zob. [Biblioteka Functions i `/readyz`](#biblioteka-functions-i-readyz) |

Nagłówki żądania: `X-Client-Id` (wymagany, znaki `[A-Za-z0-9._-]`, 1–64) i opcjonalny
`X-Request-Id` (najwyżej 128 znaków, dłuższy daje 400 bez rekordu w logu decyzji; trafia tylko
do logu decyzji, limiter go nie używa).

### Strategie

| `{strategy}` | Algorytm | Klucz klienta | Funkcja Valkey |
|---|---|---|---|
| `fixed` | okno stałe: licznik; okno zaczyna się przy pierwszym wpuszczonym żądaniu i trwa dokładnie `RL_WINDOW_MS` | `rl:{<client>}:fw` (string z TTL) | `rl_fixed` |
| `sliding` | okno przesuwne: w dowolnych `RL_WINDOW_MS` najwyżej `RL_LIMIT` wpuszczeń | `rl:{<client>}:sw` (sorted set wpuszczonych żądań) | `rl_sliding` |
| `naive` | okno stałe bez atomowości: `GET`, porównanie w Pythonie, `SET` (zob. niżej) | `rl:{<client>}:naive` (string z TTL) | brak |

Każda decyzja to jedno wywołanie `FCALL` (jedna runda sieciowa) na primary, który trzyma slot
klienta. Funkcja z biblioteki `ratelimit` (`src/srpr/limiter/ratelimit.lua`) atomowo sprawdza i
aktualizuje stan, więc limit jest globalny niezależnie od liczby instancji aplikacji. Czas pochodzi
z `TIME` serwera (`server_time_ms` w logu decyzji). Odrzucone żądania nie zużywają limitu.
W `sliding` elementem zbioru jest `request_id` wygenerowany przez aplikację (UUID), nigdy
`X-Request-Id` od klienta.

Strategia `naive` (klucz `rl:{<client>}:naive`, `src/srpr/limiter/naive.py`) to punkt odniesienia
dla wersji atomowych: `GET`, porównanie w Pythonie, `SET` (pierwszy raz z `PX`, potem z `KEEPTTL`).
To dwie rundy sieciowe bez atomowości, więc przy współbieżnych żądaniach jednego klienta wpuszcza
więcej niż limit. `server_time_ms` w logu decyzji jest `null`, a `X-RateLimit-Reset` to całe okno.

### Biblioteka Functions i `/readyz`

Plik `ratelimit.lua` jest zasobem pakietu `srpr.limiter` (trafia do wheela i do obrazu).

- **Start instancji:** jedno `FUNCTION LOAD REPLACE` na każdym primary, zanim instancja zacznie
  przyjmować żądania. Każda instancja ładuje więc własną wersję biblioteki, a repliki dostają ją
  przez replikację. W trybie klastra lista primary to właściciele slotów według `CLUSTER NODES`
  pytanych bezpośrednio węzłów z `VALKEY_NODES`. Liczą się odpowiedzi, które przyszły w limicie
  czasu. Gdy widoki się różnią (np. odcięty stary primary wciąż uważa sloty za swoje), zakres slotów
  należy do primary z najwyższym `configEpoch`, tak jak rozstrzyga sam klaster. Polecenie trafia do
  każdego primary osobno i równolegle.

  Route `AllPrimaries` klienta GLIDE nie wystarcza. Obejmuje tylko primary z mapy slotów klienta,
  z którymi klient ma połączenie, a klient odświeża tę mapę dopiero pod ruchem na dany shard albo
  przy okresowym sprawdzeniu. Dlatego martwy primary, który wciąż ma sloty, zostałby po cichu
  pominięty, a świeżo promowany primary również. Polecenie mogłoby za to trafić do starego
  primary, który wrócił już jako replika. Każde wywołanie ma limit `VALKEY_REQUEST_TIMEOUT_MS`.
- **Valkey niedostępny przy starcie:** instancja i tak startuje (`/healthz` = 200). Ładowanie jest
  ponawiane w tle po 0,5, 1, 2 i 4 s, a potem co 5 s, aż do skutku, z wpisem WARNING przy
  każdej nieudanej próbie. Do tego czasu `/readyz` zwraca 503.
- **`/readyz`:** jedno odczytanie topologii (jak wyżej) na wywołanie, wspólne dla wszystkich
  sprawdzeń. W trybie klastra każdy właściciel slotów musi odpowiedzieć na `CLUSTER INFO`
  z `cluster_state:ok`. Martwy albo zawieszony primary, którego replika jeszcze nie przejęła, daje
  503 z adresem węzła (np. `172.25.0.11:6379: timed out`). 503 może też przyjść bez adresu, gdy
  żaden węzeł z `VALKEY_NODES` nie odpowie w limicie czasu (`CLUSTER NODES of …`). W trybie
  standalone wystarczy odpowiedź na `PING`.

  Potem `FUNCTION LIST LIBRARYNAME ratelimit` na każdym primary. Jeśli któremuś brakuje biblioteki,
  instancja od razu ładuje ją ponownie (WARNING „missing on some primary, loading it again”)
  i odpowiada 200, gdy się uda. Endpoint korzysta z tego samego klienta co decyzje i nie blokuje
  ich obsługi.

  200 oznacza, że klaster jest sprawny według węzłów i biblioteka jest na każdym primary.
  `/readyz` nie sprawdza:
  - możliwości zapisu, np. `NOREPLICAS` przy `min-replicas-to-write` albo `OOM`;
  - tego, czy klient GLIDE tej instancji kieruje już ruch shardu do nowego primary. Przy
    zawieszonym starym primary `/readyz` zwraca 200 po failoverze, choć decyzje dla tego shardu
    nadal kończą się timeoutem (zob. niżej).
- **Failover:** promowana replika ma już bibliotekę (biblioteki replikują się jak dane), więc
  decyzje wracają bez ponownego ładowania.
- **Primary, który wrócił pusty przed failoverem** (np. restart bez danych AOF): ani on, ani jego
  replika, która zsynchronizuje się od niego, nie mają biblioteki. `FCALL` na tym shardzie kończy
  się wtedy błędem `Function not found`. Ta decyzja zapada według `FAIL_MODE` (`error_type` =
  `server`) i nie jest ponawiana. Instancja od razu uruchamia w tle ponowne `FUNCTION LOAD
  REPLACE` na wszystkich primary (WARNING „Function not found in a decision, loading the Functions
  library again”). Naraz działa najwyżej jedno takie doładowanie, a kolejne może ruszyć najwcześniej
  po 1 s, więc seria błędnych decyzji daje jedno doładowanie, a nie jedno na żądanie. Gdy nie ma
  ruchu, brak biblioteki wykrywa najbliższe wywołanie `/readyz` (w Compose healthcheck co 5 s).

### Zawieszony lub odcięty primary (ograniczenie klienta GLIDE 2.6.0)

Po `docker kill` primary połączenie TCP się zamyka i klient wraca kilkaset milisekund po promocji
repliki. Inaczej jest, gdy primary wisi, ale nie zamyka połączeń:

- **Proces zamrożony** (`docker pause`, SIGSTOP). Decyzje dla tego shardu kończą się timeoutem aż
  do wznowienia węzła, także długo po failoverze. W pomiarach przy pauzie 45 s nie było powrotu ani
  razu. Klient nie odświeża mapy slotów po timeoutach. Okresowe sprawdzenie topologii pyta losowe
  węzły bez limitu czasu: gdy trafi na zawieszony węzeł, czeka na niego do wznowienia i blokuje
  kolejne sprawdzenia. Krótszy interwał tego nie zmienia. Obejścia w aplikacji nie ma.
- **Primary odcięty od reszty klastra, ale osiągalny dla aplikacji** (partycja). Po
  `cluster-node-timeout` węzeł odpowiada `CLUSTERDOWN`, a odpowiedź na sprawdzenie topologii
  przychodzi. Okresowe sprawdzenie (`VALKEY_TOPOLOGY_CHECK_S`, domyślnie co 1 s) przełącza wtedy
  ruch na nowy primary w ciągu ok. 1 s od failoveru. Przy domyślnym interwale GLIDE (60 s) ruch nie
  wrócił aż do usunięcia partycji (45 s).

GLIDE ogranicza też same odświeżenia mapy slotów: następne może ruszyć dopiero 15–30 s po
poprzednim. Odświeżenie tuż po wcześniejszej zmianie topologii może się więc opóźnić.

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
| `VALKEY_TOPOLOGY_CHECK_S` | `1` | tryb klastra: co ile sekund klient GLIDE sprawdza topologię (1–3600; domyślnie w GLIDE 60 s); zob. [Zawieszony lub odcięty primary](#zawieszony-lub-odcięty-primary-ograniczenie-klienta-glide-260) |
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

`tests/integration/` sprawdza na prawdziwym serwerze Valkey (tryb standalone) bibliotekę Functions,
mapowanie błędów klienta i pełną ścieżkę aplikacji: HTTP → `FCALL` dla `fixed` i `sliding`,
ładowanie biblioteki przy starcie i `/readyz`. Bez `VALKEY_HOST` testy są pomijane; z
`VALKEY_REQUIRED=1` brak `VALKEY_HOST` jest błędem. Wymagają osobnego, jednorazowego serwera:
testy usuwają i ładują bibliotekę `ratelimit` i na chwilę wstrzymują wszystkich klientów serwera
(`CLIENT PAUSE`).

`tests/integration/test_cluster_valkey.py` sprawdza to samo na prawdziwym kliencie klastrowym.
Wymaga jednowęzłowego klastra, który ma wszystkie sloty i ogłasza adres, pod którym łączą się
testy (`cluster-announce-ip`). Adres podają `VALKEY_CLUSTER_HOST` i `VALKEY_CLUSTER_PORT`. Bez
nich testy są pomijane, a z `VALKEY_REQUIRED=1` brak adresu jest błędem. W CI węzeł uruchamia
osobny krok `docker run`, bo kontenerowi usługi GitHub Actions nie można zmienić polecenia.

```sh
docker run -d --name valkey-test -p 127.0.0.1:6380:6379 valkey/valkey:9.2.0
docker run -d --name valkey-test-cluster -p 127.0.0.1:7001:7001 valkey/valkey:9.2.0 \
  valkey-server --port 7001 --cluster-enabled yes --cluster-announce-ip 127.0.0.1
docker exec valkey-test-cluster valkey-cli -p 7001 cluster addslotsrange 0 16383
VALKEY_HOST=127.0.0.1 VALKEY_PORT=6380 VALKEY_CLUSTER_HOST=127.0.0.1 VALKEY_CLUSTER_PORT=7001 \
  uv run pytest tests/integration
docker rm -f valkey-test valkey-test-cluster
```

## Cały system lokalnie

`infra/local/compose.yaml` uruchamia razem z klastrem trzy instancje aplikacji `app-1`…`app-3`
w trybie `cluster`. Obraz `rl-app:local` buduje się z `Dockerfile` repozytorium przy pierwszym
`up`; po zmianie kodu trzeba dodać `--build`. Instancje startują dopiero po udanym
`cluster-init`. Ich healthcheck co 5 s wywołuje `/readyz`, które przy okazji doładowuje brakującą
bibliotekę Functions.

```sh
mkdir -p results    # musi istnieć przed up, inaczej Compose zgłosi błąd montowania
docker compose -f infra/local/compose.yaml up -d --build --wait
docker compose -f infra/local/compose.yaml ps
```

`--wait` kończy się, gdy klaster jest stabilny, a instancje są zdrowe. Katalog `results` musi
istnieć przed `up`: bez niego Docker utworzyłby go jako root i instancje (UID 1000) nie mogłyby
pisać logu, dlatego montowanie ma wyłączone automatyczne tworzenie katalogu.

Przykładowe żądania (porty 8081–8083 to `app-1`…`app-3`):

```sh
curl -s localhost:8081/readyz
curl -i -H 'X-Client-Id: alice' localhost:8081/limited/sliding
curl -i -H 'X-Client-Id: alice' -H 'X-Request-Id: test-1' localhost:8082/limited/fixed

# Ten sam klient na trzech instancjach: limit jest wspólny (domyślnie 100 w 10 s),
# więc 120 szybkich żądań daje 100 × 200 i 20 × 429.
for i in $(seq 1 120); do
  curl -s -o /dev/null -w '%{http_code}\n' -H 'X-Client-Id: bob' "localhost:808$((i % 3 + 1))/limited/fixed"
done | sort | uniq -c
```

Odpowiedź zawiera nagłówki `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset` (ms),
`X-Instance-Id` i `X-Request-Id`; odpowiedź 429 także `Retry-After` (s).

Logi:

- log decyzji: `results/<RUN_ID>/decisions/app-N.jsonl` w katalogu repozytorium (domyślnie
  `results/local/decisions/`), jeden wiersz JSON na decyzję, pliki należą do UID 1000;
- log diagnostyczny instancji: `docker compose -f infra/local/compose.yaml logs -f app-1` (albo
  `docker logs rl-app-1`).

Parametry instancji (zmienne środowiskowe przy `up`):

| Zmienna | Domyślnie | Znaczenie |
|---|---|---|
| `RL_LIMIT` | 100 | limit L |
| `RL_WINDOW_MS` | 10000 | okno W w ms |
| `FAIL_MODE` | `open` | `open` albo `closed` |
| `RUN_ID` | `local` | przebieg: log decyzji w `results/<RUN_ID>/decisions/` |
| `VALKEY_REQUEST_TIMEOUT_MS` | 500 | timeout pojedynczego wywołania Valkey |
| `VALKEY_TOPOLOGY_CHECK_S` | 1 | interwał okresowego sprawdzania topologii przez klienta (s) |
| `LOG_LEVEL` | `INFO` | poziom logu diagnostycznego |
| `VALKEY_MODE`, `VALKEY_NODES` | `cluster`, węzły 172.25.0.11–16 | tryb i adresy startowe (wariant standalone niżej) |

Tak jak parametry węzłów trzeba je podawać przy każdym `up`. Zmieniona wartość odtwarza tylko
instancje aplikacji, a węzły zostają, jeśli ich parametry się nie zmieniły. Przykład:

```sh
RUN_ID=20261201-143005-kill-r01 FAIL_MODE=closed docker compose -f infra/local/compose.yaml up -d --wait
```

Wariant standalone: te same trzy instancje łączą się z `valkey-standalone`. Klaster też działa,
bo instancje zależą od `cluster-init`, ale nie dostaje ruchu.

```sh
VALKEY_MODE=standalone VALKEY_NODES=172.25.0.20:6379 \
  docker compose -f infra/local/compose.yaml --profile standalone up -d --wait
```

Zatrzymanie: `docker compose -f infra/local/compose.yaml --profile standalone down -v`. Logi
w `results/` zostają.

## Wstrzykiwanie awarii

Moduł `srpr.faults` (klasa `Faults`, operacje asynchroniczne) wstrzykuje awarie w lokalny klaster
i odczytuje jego stan. Wszystkie polecenia idą przez Docker CLI (`docker exec` w kontenerach
`rl-valkey-N` i `rl-net-N`), bez roota i bez dodatkowych pakietów. Węzły mają nazwy usług:
`valkey-1`…`valkey-6`.

| Operacja (Python) | CLI | Realizacja |
|---|---|---|
| `topology()` | `topology [--json]` | CLUSTER INFO, CLUSTER NODES i INFO replication z każdego węzła |
| `node_for(client)` | `node-for CLIENT` | slot klienta liczony jak w logu decyzji (`srpr.limiter.keys.client_slot`), potem właściciel slotu |
| `wait_stable(timeout, stable_for)` | `stable [--timeout S] [--stable-for S]` | te same warunki co w `cluster-init` |
| `kill` / `start` | `kill N`, `start N` | `docker kill`; `docker start` + `docker restart -t 0 rl-net-N` + czekanie na PING |
| `stop(node, failover)` | `stop N [--failover]` | `shutdown-on-sigterm` + `docker stop` |
| `partition(node, peers, ports)` / `heal` | `partition N --from-cluster` albo `--peers …` (`--ports …`), `heal N` | iptables, łańcuch `RLFAULT` w przestrzeni sieciowej węzła |
| `isolate` / `reconnect` | `isolate N`, `reconnect N` | `docker network disconnect` / `connect --ip` |
| `delay(node, ms, jitter, loss, only_replication_to)` / `clear_delay` | `delay N MS [--jitter MS] [--loss %] [--replication-to R]`, `clear-delay N` | tc netem na `eth0` węzła |
| `pause` / `unpause` | `pause N`, `unpause N` | `docker pause` / `unpause` |
| `throttle_cpu(node, cpus)` / `unthrottle` | `throttle N CPUS`, `unthrottle N` | `docker update --cpus` |
| `config_set(node, parameter, value)` | `config-set N\|all PARAMETR WARTOŚĆ` | `CONFIG SET` na jednym albo na wszystkich węzłach (`"all"`) |
| `save_snapshot(run_dir, label)` | `snapshot RUN_DIR ETYKIETA` | surowe CLUSTER INFO, CLUSTER NODES i INFO replication każdego węzła w `RUN_DIR/cluster/ETYKIETA/<węzeł>.txt` |

Każda operacja dopisuje jeden wiersz JSON do pliku zdarzeń przebiegu (`results/<run_id>/events.jsonl`,
w CLI opcja `--events`), także wtedy, gdy się nie powiedzie. Pola: `t_start_host_ms`,
`t_end_host_ms` (zegar ścienny hosta, ten sam co w logu decyzji aplikacji), `t_start_mono_ns`,
`t_end_mono_ns` (zegar monotoniczny), `duration_ms`, `action`, `target`, `params`, `result`
(np. węzeł i slot znalezione przez `node_for`, a przy `wait_stable` chwila, od której klaster był
stabilny), `ok`, `error`. Faktyczny moment awarii leży między początkiem a końcem polecenia.
Nieudane polecenie zgłasza `CommandError` z treścią stderr, a jego rekord zachowuje to, co zdążyło się
wykonać (np. `start`: chwila `docker start`). Rekord powstaje po zakończeniu operacji, więc przy
operacjach równoległych kolejność wierszy w pliku nie jest kolejnością startu. Przed analizą trzeba
sortować po `t_start_mono_ns`.

```sh
uv run python -m srpr.faults stable                  # przed każdą awarią
uv run python -m srpr.faults node-for client-a       # np. valkey-2
uv run python -m srpr.faults --events results/demo/events.jsonl kill valkey-2
uv run python -m srpr.faults topology                # po ~7 s sloty przejmuje replika
uv run python -m srpr.faults --events results/demo/events.jsonl start valkey-2
uv run python -m srpr.faults partition valkey-1 --from-cluster
uv run python -m srpr.faults heal valkey-1
uv run python -m srpr.faults delay valkey-1 500 --replication-to valkey-5
uv run python -m srpr.faults clear-delay valkey-1
uv run python -m srpr.faults config-set all cluster-node-timeout 2000
uv run python -m srpr.faults snapshot results/demo before
```

```python
from srpr.faults import Faults

faults = Faults(f"results/{run_id}/events.jsonl")
topo = await faults.wait_stable()  # 1. stabilność, zanim opóźnienie zacznie działać
primary = await faults.node_for("client-a")
replica = topo.replicas_of(primary)[0]
await faults.delay(primary, 500, only_replication_to=replica)  # 2. opóźnienie replikacji
await asyncio.sleep(5)  # 3. odczekanie (skoki lagu tuż po włączeniu)
await faults.kill(primary)  # 4. awaria
```

Kolejność jest istotna: `wait_stable` po włączeniu opóźnienia replikacji przy ruchu zapisów nigdy
nie przejdzie, bo replika stale zostaje w tyle. `delay(…, 0)` niczego nie instaluje (rekord ma
`applied: false`), więc seria przebiegów może użyć D = 0 jako poziomu odniesienia bez osobnego kodu.

Pułapki:

- `wait_stable` trzeba wywołać przed każdą awarią. Zaraz po założeniu klastra albo po powrocie
  węzła replika jeszcze się synchronizuje i nie przejmie roli primary. Warunek offsetu (offset
  repliki nie mniejszy niż offset primary odczytany wcześniej) jest spełniony także przy ruchu zapisów.
- Termin `wait_stable` jest twardy. Sukces jest możliwy tylko wtedy, gdy sprawdzenie zakończone przed
  terminem potwierdzi całe okno `stable_for`. Przerwy i polecenia są skracane do pozostałego czasu,
  więc `interval` musi być wyraźnie mniejszy od `timeout`.
- `topology()` łączy widoki wszystkich węzłów. Właściciela slotu wyznacza deklaracja z najwyższym
  configEpoch, tak jak w Valkey Cluster. Nie wystarczy wziąć jednego „najnowszego” widoku: węzeł,
  który głosował w wyborach, ma już wyższy currentEpoch, ale może jeszcze pokazywać starego właściciela.
  `wait_stable` wymaga, żeby każdy widok zgadzał się z tą połączoną mapą slotów.
- Po restarcie węzła poza `start()` (`docker start`, `docker compose up` lub `restart`) kontener
  `rl-net-N` zostaje w starej przestrzeni sieciowej. Trzeba wtedy wykonać `docker restart -t 0 rl-net-N`.
  Do tego czasu `partition` i `delay` kończą się błędem „the helper is not in the network namespace”,
  bo bez tej kontroli reguły iptables trafiłyby do starej przestrzeni i nie działałyby.
- Restart węzła usuwa jego reguły iptables i tc, więc działa jak niejawne `heal` i `clear-delay`.
- `partition` jest asymetryczna: węzeł traci łączność z podanymi węzłami, ale aplikacje i host nadal
  go widzą. Odcięty primary przyjmuje więc zapisy, które po failoverze przepadają. Reguły kolejnych
  wywołań się sumują aż do `heal`. `isolate` odcina węzeł od wszystkich, także od aplikacji.
- `reconnect` zawsze podaje adres węzła (`--ip`). Bez niego Docker nadałby najniższy wolny adres.
  Po `isolate` i `reconnect` interfejs jest nowy, więc opóźnienia tc znikają, a reguły iptables zostają.
- `delay` działa tylko na ruchu wychodzącym z węzła. Wariant `--replication-to` opóźnia wyłącznie
  strumień replikacji do jednej repliki: klaster nie widzi awarii, a klienci nie widzą opóźnienia.
  Tuż po włączeniu lag skacze nawet do kilku sekund, dlatego przed następną awarią trzeba odczekać
  kilka sekund. Bez sztucznego opóźnienia replikacja trwa lokalnie ułamek milisekundy i `kill`
  primary nie gubi zapisów.
- `throttle` nie przyjmuje 0, bo `docker update --cpus 0` niczego nie resetuje. `unthrottle` ustawia
  limit równy liczbie CPU hosta. Ograniczenie CPU widać dopiero przy obciążeniu bliskim maksimum.
- Pierwsze użycie netem automatycznie ładuje moduły jądra hosta (`sch_netem`, `sch_prio`, `cls_u32`).
  Zostają załadowane do restartu hosta.
- Stan jest odczytywany poleceniem `timeout 5 valkey-cli -h <adres węzła>` wewnątrz kontenera węzła.
  Po przekroczeniu limitu proces w kontenerze też się kończy. Partycja i opóźnienie nie ukrywają
  węzła, bo ruch do własnego adresu idzie przez `lo`. Węzeł zabity, zamrożony (`pause`) albo odłączony
  (`isolate`) nie odpowiada i w `topology` ma `reachable: false`.
- netem ma kolejkę 100 000 pakietów. Domyślna kolejka (1000) przy 500 ms opóźnienia mieści tylko
  2000 pakietów/s, a nadmiar netem po cichu odrzuca.
- `config_set` nie zapisuje zmiany na dysku. Węzeł uruchomiony ponownie (`start` po `kill` lub `stop`)
  wraca do wartości z wiersza poleceń, czyli ze zmiennych przy `up`. Po każdym restarcie węzła parametry
  przebiegu trzeba więc ustawić jeszcze raz. Gdy część węzłów odmówi, `config_set` zgłasza błąd z ich listą,
  a pozostałe węzły zostają z nową wartością.
- `topology()` też zapisuje zdarzenie. Do częstego odpytywania lepiej użyć osobnego obiektu
  `Faults()` bez pliku zdarzeń.

Testy integracyjne modułu (marker `docker`) zabijają i odcinają węzły, więc wymagają osobnego
środowiska bez danych eksperymentów. Bez `RL_DOCKER_TESTS=1` są pomijane:

```sh
mkdir -p results
docker compose -f infra/local/compose.yaml up -d
docker compose -f infra/local/compose.yaml wait cluster-init
RL_DOCKER_TESTS=1 uv run pytest -m docker -v -s   # ok. 3 min
docker compose -f infra/local/compose.yaml --profile standalone down -v
```

## Demo

`scripts/demo.sh` pokazuje krok po kroku (Enter): klaster i trzy instancje z limitem 100 żądań
na 60 s, 120 żądań jednego klienta rozłożonych na wszystkie instancje (100 × 200, 20 × 429),
węzeł z licznikiem klienta, kill tego primary pod ruchem (okno fail-open, potem znowu 429 z nowego
primary) i powrót węzła jako repliki.

## Eksperymenty

Moduł `srpr.experiments` przeprowadza eksperymenty E0–E6 na środowisku lokalnym: sam uruchamia
Compose z parametrami przebiegu, generuje obciążenie k6 (obraz `grafana/k6:2.4.0`, kontener
w sieci `rl` pod adresem 172.25.0.50), wstrzykuje awarie przez `srpr.faults` i liczy wyniki.
Środowisko musi być na wyłączność eksperymentów (przebiegi odtwarzają kontenery i zabijają węzły).

```sh
mkdir -p results
uv run python -m srpr.experiments run e0 e1 e3 e4 e5 e6   # ok. 40 min
uv run python -m srpr.experiments run e2a e2b             # ok. 10 min
uv run python -m srpr.experiments report                  # docs/wyniki/README.md + wykresy
docker compose -f infra/local/compose.yaml --profile standalone down -v
```

| Eksperyment | Co robi |
|---|---|
| E0 | rozkład 10 000 klientów na shardy, sloty kluczy `rate:client:A/B/C`, hash tag, CROSSSLOT |
| E1 | B ∈ {200, 500, 1000} równoczesnych żądań jednego klienta na 3 instancje; naive, fixed, sliding |
| E2 | standalone vs klaster, rosnące tempo, 10 000 klientów, sliding; seria A: pełny Valkey, seria B: 0,2 rdzenia na węzeł |
| E3 | kill primary gorącego klienta pod obciążeniem; NODE_TIMEOUT 2000/5000/15000, fail-open i fail-closed |
| E4 | opóźniona replikacja (0/100/500 ms) i kill primary: utracone wpuszczenia |
| E5 | primary odcięty od klastra na 20 s; min-replicas-to-write 0/1, fail-open i fail-closed |
| E6 | opóźnienie sieci 20/100/600 ms na jednym primary |

Każdy przebieg zapisuje katalog `results/<run_id>/`: `run.json` (parametry, wersje, commit,
chwile awarii), `decisions/` (log decyzji instancji; w E2 usuwany po analizie, bo ma ok. 1 GB),
`client/` (podsumowanie k6 i log żądań `requests.csv`: `start_ms,status,duration_ms,error_code,
client_id,client_request_id,strategy,scenario`), `events.jsonl` (awarie), `cluster/` (migawki
klastra przed i po) oraz `analysis.json` (metryki). Główna miara poprawności to nadwyżka:
największa liczba wpuszczeń jednego klienta w jednym oknie minus L, liczona według semantyki
strategii na czasie serwera Valkey; decyzje podjęte bez Valkey (`fail_open`, `fail_closed`)
są liczone osobno.

Tempa E2 są dobrane do maszyny z 32 rdzeniami: przy jednym procesie na instancję granicą jest
aplikacja (ok. 45 tys. decyzji/s), dlatego seria B ogranicza Valkey, żeby pokazać skalowanie klastra.
