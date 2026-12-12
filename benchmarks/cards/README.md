# Cards benchmark

Federated queries over card-fraud data held in several systems: a card
registry and a processor log in PostgreSQL, a CRM export and an MCC list as
EDN Lines files, and native Datalevin place, code and MCC dimensions. Most
queries join two or three of these sources through key-format and spelling
bridges. This is the Cards domain of the HetFed draft spec (section 3),
built as its own benchmark. Its shared harness is in
[`../common`](../common/README.md).

## Run it

PostgreSQL must be running locally. The database `cards_bench` is created
if missing; set `CARDS_PG_URL` to use another one.

```sh
benchmarks/cards/fetch.sh                 # about 280 MB download, checksummed
clojure -M:cards generate                 # about 2 minutes
clojure -M:cards run                      # m1, m6 and m24 windows
clojure -M:cards run '{:windows [:m1] :warm 1 :tasks [:c5 :c7]}'
```

`generate` takes options as EDN: `:windows` and `:steps` (`:load`,
`:sources`, `:windows` and `:derive`). `run` takes the following options.

| Option | Default | Purpose |
| --- | --- | --- |
| `:windows` | `[:m1 :m6 :m24]` | Also `:all`, after `generate` derives it. |
| `:tasks` | all | Task ids from `queries/tasks.edn`. |
| `:forms` | `[:rules :expanded]` | The expanded form runs only for tasks that use rules. |
| `:warm` / `:bulk-warm` | `5` / `1` | Warm repetitions after the cold one. |
| `:timeout-ms` | `900000` | The query timeout. |
| `:limits` | `{}` | Query-source limits; the default is Datalevin's. |
| `:raised-limits` | see `run.clj` | A task that fails on a limit is measured again with these limits. Both results are reported. |
| `:explain?` | `true` | Capture `d/explain {:run? true}` for the rules form. |

Every file goes under the ignored `.work` directory:

| Path | Contents |
| --- | --- |
| `data/` | Downloads. |
| `exports/` | The CRM, MCC and ZCTA exports, as EDN Lines and CSV. |
| `native/<window>/` | The Datalevin dimensions. |
| `windows.edn` | Each window's bounds, point transaction and row count. |
| `results/` | One EDN report per run, plus the bulk output files. |

The report records the environment and PostgreSQL settings. For each task,
window and form it also records:

- the oracle's time;
- the answer check;
- cold and warm timings;
- failures;
- the limit profile;
- the executed plan.

## Layout

| Path | Contents |
| --- | --- |
| `fetch.sh`, `checksums.sha256` | Downloads, pinned by SHA-256. |
| `src/.../cards/generate.clj` | Loads the sources, synthesizes users and cards, and writes the exports, oracle tables and native dimensions. |
| `src/.../cards/normalize.clj` | `fold_ws`, `fold_city`, `zip5`, `us_state` and the place-key table from spec section 3.4. |
| `src/.../cards/sources.clj` | The federation sources: PostgreSQL `$txn`, `$cards` and `$err`, and the file sources `$crm` and `$mcc`. |
| `src/.../cards/run.clj` | Runs the tasks and checks them against the oracle. |
| `queries/rules.edn`, `queries/tasks.edn` | The Datalog. |
| `sql/<task>.sql` | Reference SQL. `{dims}` is the window's dimension schema. |

The oracle is the same PostgreSQL database:

- `bank` holds the sources;
- `oracle` holds the exports with an explicit position column;
- `dims_<window>` holds the native dimensions as tables.

## Data

| Source | Rows | Origin |
| --- | --- | --- |
| `bank.transactions` | 24,386,900 | IBM TabFormer `card_transaction.v1.csv`. `txn_id` is the 0-based row. |
| `bank.transaction_errors` | 390,151 | The log's `Errors?` column, one row per error. |
| `bank.cards` | 6,139 | Synthesized, one per (user, card index) in the log. |
| CRM export | 1,990 | Synthesized, with no id field. A person is their 0-based position (`[:record-ordinal 0]`); positions 1990 to 1999 are omitted. |
| MCC list | 981 | `greggles/mcc-codes`. |
| ZCTA centroids | 33,791 | 2023 Census Gazetteer. |

| Window | Bounds | Transactions |
| --- | --- | --- |
| `m1` | [2019-12-01, 2020-01-01) | 146,579 |
| `m6` | [2019-07-01, 2020-01-01) | 869,081 |
| `m24` | [2018-01-01, 2020-01-01) | 3,445,553 |

Users and cards are synthesized with a fixed seed (spec section 9, item 2),
because the TabFormer users and cards files are only on Kaggle:

- A person's home ZIP is the most frequent ZIP in their transactions; the
  city and state come with it.
- The other fields are random but deterministic.

## Differences from the spec

The spec revision of 2026-12-12 includes these query fixes: the online
test trims whitespace, C6 has `:with ?t`, C10 counts fraud with a second
query instead of `if`, C13 adds the window count, P2 is split, and B-A1
reads unplaced rows through `txn-unplaced`. What still differs:

1. **Expanded form.** The `expand` function in `../common` generates it
   instead of storing it.
2. **Measurement.** One process runs each window. Cold is the first run in
   that process, and the stores are not restarted. Statement logs are not
   captured.
3. **Data facts.** Every zip-less transaction with a state is abroad, so
   the `us-city` method has no spellings, and only online rows lack a
   state.

## First results (2026-12-12)

Run on a 12-core, 36 GiB Mac with PostgreSQL on the same host. Every answer
that completed matched the oracle. "Raised" means the task passed only with
`:raised-limits`.

| Window | Pass, default limits | Pass, raised limits | Fail |
| --- | --- | --- | --- |
| `m1` | p1a–d, p2b, p3, c1a–c, c2–c5, c8, c11, c12 | p2a, c6, c7, c10, b-a1 | c9, c13 |
| `m6` | p1a–d, p2b, p3, c1a–c, c2–c5, c8, c12 | p2a, c7, c10, c11 | c6, c9, c13, b-a1 |
| `m24` | p1a–d, p2b, p3, c1a–c, c2–c5, c8, c12 | none | p2a, c6, c7, c9–c11, c13, b-a1 |
| `m1`, after fixes 1 and 6 | p1a–d, p2a, p2b, p3, c1a–c, c2–c5, c8, c10–c12 | c6, c7, b-a1 | c9, c13 |
| `m6`, after fixes 1 and 6 | p1a–d, p2b, p3, c1a–c, c2–c5, c8, c12 | p2a, c7, c10, c11, b-a1 (expanded) | c6, c9, c13, b-a1 (rules) |

Findings for the engine:

1. **Request limit (fixed).** A PostgreSQL scan fetched about 128 rows per
   request, and every page was counted, so the default limit of 1,024
   external requests stopped any row-returning scan near 131k rows. Pages
   of an open portal are now continuations: they wait for concurrency and
   rate but are not counted. After the fix, no task fails on requests; on
   m1, p2a and c10 pass with default limits, and every remaining
   default-limit failure is retained bytes.
2. **Retained memory.** With raised limits, scans that join external rows
   to native or file data retain 8 GiB or more at m24: c6, c7, c10, c11,
   p2a and b-a1.
3. **Native joins.** c13 (`txn-place` with `customer-home`) retains 10 GiB
   already at m1. c9, after expansion, retains 10 GiB on the native side.
4. **Negation.** An external `not` may hold only patterns and allowlisted
   predicates: a rule call (c9) or a nested `not` inside it is
   unsupported. B-A1 avoids this with a positive rule.
5. **Functions.** `if` and `str` are rejected while planning; `identity`
   and `ground` are accepted.
6. **Seq clauses (fixed).** A `not` clause built as a seq, not a list,
   parsed but failed later as an unsupported value. The query-source path
   now writes every seq in the query form as a list.
7. **Forms.** The expanded form of `txn-place` lookups (c1c, c2) is 5–6
   times faster than the rules form; for the grouped c5 the two forms are
   equal.
8. **The oracle.** It is 10 to 100 times faster on every passing scan task
   (c7 at m6: 71 s against 0.35 s).
