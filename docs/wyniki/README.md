# Wyniki eksperymentów

Wygenerowane poleceniem `uv run python -m srpr.experiments report` z przebiegów w `results/` (środowisko lokalne, jeden host). Liczby z kilku powtórzeń: średnia i [zakres]. „Ponad limit” = największa liczba wpuszczeń jednego klienta w jednym oknie minus L, liczona według semantyki strategii na czasie serwera Valkey. „Decyzje bez Valkey” = fail_open albo fail_closed.

## E0. Podział kluczy na shardy

| primary | klientów z 10 000 |
|---|---|
| valkey-1 | 3321 |
| valkey-2 | 3343 |
| valkey-3 | 3336 |


| klucz | slot | węzeł |
|---|---|---|
| `rate:client:A` | 10049 | valkey-2 |
| `rate:client:B` | 5922 | valkey-2 |
| `rate:client:C` | 1795 | valkey-1 |


Hash tag: `rl:{A}:fw` → 6373, `rl:{A}:sw` → 6373. MGET kluczy dwóch klientów: `CROSSSLOT Keys in request don't hash to the same slot`.

## E1. Równoczesne żądania jednego klienta (L = 100)

| strategia | B | przebiegi | wpuszczone | p99 decyzji [ms] |
|---|---|---|---|---|
| fixed | 200 | 1 | 100 | 4,245 |
| naive | 200 | 1 | 200 | 3,502 |
| sliding | 200 | 1 | 100 | 11,94 |
| fixed | 500 | 1 | 100 | 14,31 |
| naive | 500 | 1 | 500 | 8,135 |
| sliding | 500 | 1 | 100 | 13,43 |
| fixed | 1000 | 1 | 100 | 13,94 |
| naive | 1000 | 1 | 1000 | 19,06 |
| sliding | 1000 | 1 | 100 | 12,62 |


![e1.png](e1.png)

## E2. Skalowanie (N = 10 000 klientów, 3 instancje)

### Seria A: pełny Valkey

| tryb | strategia | zadane [tys./s] | osiągnięte [tys./s] | p50 odp. [ms] | p99 odp. [ms] | niewysłane |
|---|---|---|---|---|---|---|
| cluster | sliding | 10 | 10,0 | 0,17 | 0,4 | 0 |
| cluster | sliding | 30 | 30,0 | 0,25 | 1,7 | 1635 |
| cluster | sliding | 50 | 43,6 | 4,72 | 66,4 | 158840 |
| standalone | sliding | 10 | 10,0 | 0,14 | 0,4 | 0 |
| standalone | sliding | 30 | 30,0 | 0,21 | 7,6 | 1861 |
| standalone | sliding | 50 | 44,9 | 5,23 | 64,2 | 125172 |


![e2a.png](e2a.png)

### Seria B: Valkey ograniczony do 0,2 rdzenia na węzeł

| tryb | strategia | zadane [tys./s] | osiągnięte [tys./s] | p50 odp. [ms] | p99 odp. [ms] | niewysłane |
|---|---|---|---|---|---|---|
| cluster | sliding | 10 | 10,0 | 0,16 | 17,2 | 0 |
| cluster | sliding | 20 | 20,0 | 0,18 | 45,1 | 939 |
| cluster | sliding | 40 | 35,1 | 10,05 | 84,5 | 117930 |
| standalone | sliding | 10 | 10,0 | 0,14 | 53,0 | 64 |
| standalone | sliding | 20 | 18,3 | 10,90 | 82,8 | 41256 |
| standalone | sliding | 40 | 19,5 | 15,21 | 96,8 | 509218 |


![e2b.png](e2b.png)

## E3. Awaria węzła: kill primary gorącego klienta (L/W 100/10 s)

| wariant | strategia | przebiegi | wpuszczone (gorący) | ponad limit | decyzje bez Valkey | niedostępność [s] |
|---|---|---|---|---|---|---|
| nt2000-closed | fixed | 1 | 700 | 0 | 237 | 2,36 |
| nt2000-closed | sliding | 1 | 700 | 0 | 237 | 2,36 |
| nt2000-open | fixed | 1 | 700 | 0 | 292 | 2,91 |
| nt2000-open | sliding | 1 | 700 | 0 | 292 | 2,91 |
| nt5000-closed | fixed | 1 | 600 | 0 | 655 | 6,55 |
| nt5000-closed | sliding | 1 | 600 | 0 | 656 | 6,55 |
| nt5000-open | fixed | 1 | 600 | 0 | 751 | 7,5 |
| nt5000-open | sliding | 1 | 600 | 0 | 751 | 7,51 |
| nt15000-closed | fixed | 1 | 600 | 0 | 2046 | 20,45 |
| nt15000-closed | sliding | 1 | 600 | 0 | 2046 | 20,45 |
| nt15000-open | fixed | 1 | 600 | 0 | 1666 | 16,65 |
| nt15000-open | sliding | 1 | 600 | 0 | 1666 | 16,65 |


Wszystkie decyzje według shardu (właściciel slotu na starcie, ostatni przebieg):


| wariant | primary | decyzje | w tym bez Valkey |
|---|---|---|---|
| nt2000-closed | valkey-1 | 40560 | 12 |
| nt2000-closed | valkey-2 | 43161 | 1575 |
| nt2000-closed | valkey-4 | 33281 | 20 |
| nt2000-open | valkey-1 | 38480 | 25 |
| nt2000-open | valkey-2 | 32242 | 14 |
| nt2000-open | valkey-3 | 46282 | 2073 |
| nt5000-closed | valkey-1 | 51480 | 5187 |
| nt5000-closed | valkey-2 | 34320 | 26 |
| nt5000-closed | valkey-4 | 31201 | 26 |
| nt5000-open | valkey-1 | 39521 | 20 |
| nt5000-open | valkey-4 | 29120 | 8 |
| nt5000-open | valkey-6 | 48362 | 5589 |
| nt15000-closed | valkey-1 | 61802 | 16858 |
| nt15000-closed | valkey-2 | 37201 | 8 |
| nt15000-closed | valkey-4 | 36000 | 10 |
| nt15000-open | valkey-2 | 39596 | 26 |
| nt15000-open | valkey-4 | 35996 | 30 |
| nt15000-open | valkey-5 | 59390 | 13180 |


![e3.png](e3.png)

## E4. Utrata zapisów: opóźniona replikacja (D ms) i kill primary (L/W 1000/60 s)

| wariant | strategia | przebiegi | wpuszczone (gorący) | ponad limit | decyzje bez Valkey | niedostępność [s] |
|---|---|---|---|---|---|---|
| d0 | fixed | 2 | 1000 | 0 | 1424 [1378–1471] | 7,185 [6,95–7,42] |
| d0 | sliding | 2 | 1000 | 0 | 1422 [1377–1468] | 7,18 [6,95–7,41] |
| d100 | fixed | 2 | 1012 [1012–1013] | 12,5 [12–13] | 1414 [1397–1432] | 7,135 [7,05–7,22] |
| d100 | sliding | 2 | 1013 [1012–1014] | 13 [12–14] | 1414 [1398–1430] | 7,135 [7,05–7,22] |
| d500 | fixed | 2 | 1092 [1092–1093] | 92,5 [92–93] | 1438 [1359–1517] | 7,26 [6,86–7,66] |
| d500 | sliding | 2 | 1092 [1092–1093] | 92,5 [92–93] | 1438 [1359–1516] | 7,26 [6,86–7,66] |


Wszystkie decyzje według shardu (właściciel slotu na starcie, ostatni przebieg):


| wariant | primary | decyzje | w tym bez Valkey |
|---|---|---|---|
| d0 | valkey-4 | 15975 | 2755 |
| d100 | valkey-3 | 15973 | 2862 |
| d500 | valkey-6 | 15972 | 3033 |

## E5. Partycja: primary odcięty od klastra na 20 s (L/W 1000/60 s)

| wariant | strategia | przebiegi | wpuszczone (gorący) | ponad limit | decyzje bez Valkey | niedostępność [s] |
|---|---|---|---|---|---|---|
| mr0-closed | fixed | 1 | 1611 | 611 | 302 | 5 |
| mr0-closed | sliding | 1 | 1611 | 611 | 302 | 5 |
| mr0-open | fixed | 1 | 1630 | 630 | 286 | 4,04 |
| mr0-open | sliding | 1 | 1630 | 630 | 286 | 4,04 |
| mr1-closed | fixed | 1 | 1212 | 212 | 2349 | 23,48 |
| mr1-closed | sliding | 1 | 1212 | 212 | 2349 | 23,48 |
| mr1-open | fixed | 1 | 1300 | 300 | 2255 | 22,54 |
| mr1-open | sliding | 1 | 1300 | 300 | 2255 | 22,54 |


Wszystkie decyzje według shardu (właściciel slotu na starcie, ostatni przebieg):


| wariant | primary | decyzje | w tym bez Valkey |
|---|---|---|---|
| mr0-closed | valkey-4 | 10000 | 604 |
| mr0-open | valkey-2 | 10001 | 572 |
| mr1-closed | valkey-3 | 10002 | 4698 |
| mr1-open | valkey-5 | 10002 | 4510 |


![e5.png](e5.png)

## E6. Wolny węzeł: opóźnienie sieci na jednym primary przez 15 s

| opóźnienie [ms] | primary | p50 decyzji [ms] | p99 decyzji [ms] | fail_open |
|---|---|---|---|---|
| 20 | valkey-1 (wolny) | 20,12 | 20,3 | 0 |
| 20 | valkey-4 | 0,11 | 0,2 | 0 |
| 20 | valkey-6 | 0,11 | 0,2 | 0 |
| 100 | valkey-1 (wolny) | 100,13 | 104,7 | 0 |
| 100 | valkey-4 | 0,13 | 0,3 | 0 |
| 100 | valkey-6 | 0,13 | 0,3 | 0 |
| 600 | valkey-1 (wolny) | 500,17 | 500,4 | 9952 |
| 600 | valkey-4 | 0,13 | 0,3 | 0 |
| 600 | valkey-6 | 0,13 | 0,3 | 0 |
