# Retail dashboard benchmark

The workload generates orders in SQLite, line items in DuckDB, and a product
catalog in a `tech.ml.dataset`. It measures paid orders by store, weekly
revenue by product category, and a single order's line items. The revenue
and detail queries join all three sources in one Datalog query.

Run from the checkout with Java 21 or newer. The runner creates and removes
its temporary database files.

```sh
clojure -M:duckdb:sqlite:tmd:dashboard-bench \
  '{:orders 128 :warmups 1 :samples 3}' benchmarks/dashboard/.work/dashboard.edn
```

For a smoke run, use `{:orders 32 :warmups 0 :samples 1}` and a fresh output
path. Each result is checked against an independent calculation on the
generated records. The EDN report includes per-card latency, result counts
and digests, and an executed plan with cursor totals grouped by source and
input dependency. Fixture loading, source setup, and plan collection are
timed separately from query samples. Use `:explain? false` to skip plan
collection. For larger runs, the report records any query budget failures.
Set `:timeout-ms` and `:limits` to control those budgets.

The runner is in `src`. It shares the JOB runners' report helpers in
`../job/src`. Reports go to the ignored `benchmarks/dashboard/.work` by
convention.
