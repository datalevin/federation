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
| `m1`, after fixes 2, 3 and 9 | p1a–d, p2a, p2b, p3, c1a–c, c2–c6, c7 (expanded), c8, c10–c12 | c7 (rules), b-a1 | c9, c13 |
| c13 only, after fix 11 | `m1` (4.8 s), `m6` (5.7 s) | `m24` (18 s) | none |
| `m24`, after fix 12 | c7 (51 s), c10 (2.4 s), c11 (6.5 s), c13 (13 s), p2a (46 s) | none | b-a1 |
| b-a1 only, after the union fix | none | `m6` (90–117 s) | `m24` (9.1 GB of 8 GiB) |
| b-a1 only, after fix 13 | none | `m6` (18 s), `m24` (75 s), both forms | none |
| c9 only, after fix 14 | `m1` (6 s) | `m6` (35 s), `m24` (100 s) | none |
| c9 only, with pricing and without per-row reflection | `m1` (4 s) | `m6` (19 s), `m24` (72 s) | none |
| c9 only, body run once in PostgreSQL | `m1` (0.35 s), `m6` (0.7 s), `m24` (2.0 s) | none | none |
| `m1`, all tasks, 2026-12-15 | all but b-a1 | b-a1 | none |
| `m6`, all tasks, 2026-12-15 | all but b-a1 and c11 (rules) | b-a1, c11 (rules) | none |
| `m24`, all tasks, 2026-12-15 | all but b-a1; p2a 1.6 s as one `DISTINCT` | b-a1 | none |
| c14, c15 (F10), after the native anti-join and `:having` fixes | `m1`, `m6`, `m24`: c14 0.34, 1.8, 2.2 s; c15 0.6 s | none | none |
| c13, c14, `txn-place` bodies in one scan (F13) | `m1`, `m6`, `m24`: c13 2.9, 3.9, 9.1 s (SQL 0.35, 2.8, 2.7 s); c14 0.36, 1.8, 2.2 s | none | none |
| c13, c14, one probe per bounded hash join | `m24`: c13 8.2 s (expanded 12.2 s), c14 2.2 s (SQL 2.6, 0.6 s) | none | none |

Findings for the engine:

1. **Request limit (fixed).** A PostgreSQL scan fetched about 128 rows per
   request, and every page was counted, so the default limit of 1,024
   external requests stopped any row-returning scan near 131k rows. Pages
   of an open portal are now continuations: they wait for concurrency and
   rate but are not counted. After the fix, no task fails on requests; on
   m1, p2a and c10 pass with default limits, and every remaining
   default-limit failure is retained bytes.
2. **Retained memory (fixed except b-a1, 12).** With raised limits, scans
   that joined external rows to native or file data retained 8 GiB or more
   at m24: c7, c10, c11, p2a and b-a1. The core charged about 6 KB per
   joined row while executing and 4 KB more per row to group the result.
   c6 is fixed by aggregating first (9).
3. **Native joins (fixed for c13, 11).** c13 (`txn-place` with
   `customer-home`) retained 10 GiB already at m1. c9, after expansion,
   retains 10 GiB on the native side.
4. **Negation (rule calls fixed, 14).** An external `not` may hold only
   patterns and allowlisted predicates: a nested `not` inside it is
   unsupported. A rule call inside it is now inlined first (14). B-A1
   avoids this with a positive rule.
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
9. **Aggregation before the join (fixed for c6).** When a grouped query's
   aggregates all come from one entity of one source and the rest of the
   query is in another compute context, the core can aggregate that
   source's part first and combine partials (`count` and decimal `sum`
   only). It splits up front when PostgreSQL estimates at most one group
   per eight rows and the rest is unfiltered, and reruns split any plan
   that runs out of memory. c6 now passes every window with default limits
   (m24: 3 s, after failing at 8 GiB); c7's expanded form passes at m1 and
   m6. c10, whose rest is native data, splits since fix 12, and c13's first
   query calls `txn-place` on the aggregated entity (now handled, 11).
10. **Estimates.** File sources report exact scan counts, and PostgreSQL
   scales per-key lookups by the selectivity of filters probed with
   `EXPLAIN`, including windows given as scalar inputs. Native reads count
   their rows for constants, scalar inputs and long or instant ranges, so
   a counted file scan no longer jumps ahead of a selective native read.
11. **Rule bodies and native lookups (c13).** A rule with several bodies
   that provably match disjoint transactions (one needs `:txn/zip`, the
   other its absence) runs as one split query per body, and their partial
   counts are added per group. Absences on the transaction join the
   PostgreSQL part. On the native side, a read sharing no variables with a
   multi-row input waits for keys, reads keyed by input values run fewest
   rows per value first, and an untyped attribute such as `:spelling/zip`
   is scanned once and hash-joined rather than scanned per key (52 s to
   2.5 s at m1). PostgreSQL group estimates now use the raw key columns
   (915,145 estimated groups became 1,628), so c13's second query splits
   up front at m24 (28.5 s to 1.5 s). c13 passes m1 and m6 with default
   limits. At m24 the zip body's outer query still retains just over
   1 GiB: its 89,448 partial rows join several native lookups each, the
   per-row charge in finding 2.
12. **Charges that outlive their rows.** A profile of live reservations at
   the peak showed most of the retained bytes were charged for memory the
   query did not hold:
   - rows bound into a file lookup became maps charged for the plan's
     column symbols and again for values the earlier step already paid
     for (887 MB of c13's 2.0 GB peak at m24);
   - partial input rows paid a 256-byte base per value and their containers
     twice;
   - native lookup keys stayed charged after their scan;
   - delegated rows were charged three or four times, through cursor
     staging, the result processor's 4 KB-per-row workspace, branch results
     and the union merge, all held to the end (15 KB per row for b-a1).

   Each charge now ends with what it pays for, borrowed immutable values
   are not charged again, and a result row whose copy is itself is charged
   once. c13's peak fell to 672 MB and b-a1's at m6 from 11.5 GB to 2.4 GB.
   c7, c11 and c13 pass m24 with default limits. c10 now splits (9) with a
   native rest, up front when it has `:having`, which fragment plans
   decline. p2a reruns with PostgreSQL's DISTINCT after the fact scan runs
   out of memory, so it passes but pays for the failed attempt.

   b-a1's union of delegated branches charged each row again for the
   merge. Staged rows now release their charges as the result charges the
   same rows. Its first query peaks at 1.8 KB per row, 5.6 GB at m24.
13. **Unions with one branch that is not a fragment (b-a1).** The rule
   `txn-unplaced` has three bodies. Two join native spellings and run as
   fragments. The third reads PostgreSQL only, so it has no native join
   key, and fragment planning declined it. That sent the whole union to the
   general path, which held over 16 GB at m24. Such a branch now runs as one
   whole relational query on the same session.
14. **Anti-joins through a native bridge (c9).** c9's `not` calls
   `txn-card`, which joins window transactions to cards through native user
   codes. Rule calls inside `not` were never inlined (the rewrite's `not`
   case could not match), so the rules form was rejected while planning.
   In the expanded form, the negation's native code reads ran before any
   key was bound: every card joined every code, 10.8 GB at m1. Native reads
   in a negation now wait for keys, and those leading to a provider's key
   run right after the lookups that bind theirs: card, then its user's
   code, then the transactions of that user. c9 now passes m1 with default
   limits; m6 and m24 need raised limits and take 35 s and 100 s, against
   2 s for SQL: each card reads every window transaction of its user.
   The body reads transactions by user, 256 users a request, and
   `bank.transactions` has no `user_id` index, so each request scans the
   window. PostgreSQL statistics now record the columns that lead an index,
   a lookup by others is charged a scan per request, a large relation's
   filters are always probed, and native reads are priced, so plans can
   compare these. Reading 869k window rows through the engine takes 14 s,
   against 1.7 s in `psql`: per-row work in the adapter and core (charging,
   copies, decoding), after removing per-row reflection in
   `plan/read-row`. A body run once, seeded by the window bounds alone, was
   tried and removed: it materialized every window match at once (failing
   m24 at 8.6 GB) and was slower at m6 (26.5 s against 21 s). It pays only
   when PostgreSQL computes the body, which it now does: a query whose
   `where` holds one `not`, with no aggregates, runs as two queries on the
   same sessions. The body runs once as a fragment (native codes, then one
   SQL join of window transactions and cards) and returns the card keys it
   reaches. The rest of the query runs as one relational query. Rows whose
   keys the body returned are dropped. The window bounds are the same in
   both, so they need no join. c9 now passes every window with default
   limits: 0.35 s, 0.7 s and 2.0 s warm, against 0.05 s, 0.35 s and 1.3 s
   for SQL.
