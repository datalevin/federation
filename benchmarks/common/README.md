# Shared benchmark harness

`src/datalevin/federation/bench/common.clj` holds what the Cards, Mobility
and Music benchmarks share. These benchmarks come from the HetFed draft
spec, split into separate benchmarks.

| Function | Purpose |
| --- | --- |
| `canonical`, `answer`, `compare-answers` | Answers as sets of string tuples. Decimals keep their scale and times are ISO-8601. A mismatch reports up to 10 missing and 10 extra tuples. |
| `row-checksum` | Order-independent bulk check: the row count and the sum, modulo 2^64, of a 64-bit hash of each row. |
| `sql-rows` | Run a reference query with `:name` parameters against the oracle. |
| `attempt`, `summary` | Timed attempts. Cold is the first attempt; warm is the median, minimum and maximum of the rest. |
| `executed-plan` | `d/explain {:run? true}`, with cursor metrics totaled per source. |
| `environment`, `postgres-settings` | The host, JVM and PostgreSQL settings recorded in each report. |
| `expand`, `merge-union` | The expanded form: one rule-free query per combination of rule bodies, with answers unioned. Partial `count` and `sum` results add, and `min` and `max` fold. This is exact only when the combined bodies are disjoint on the aggregated entities. |

Each benchmark keeps its own sources in `benchmarks/<name>/src` and adds
this directory to its alias's `:extra-paths`.
