# Query DuckDB tables

The DuckDB adapter queries primary-key tables in a local DuckDB database file
through embedded Datalevin. It offers streaming attribute scans and
parameterized primary-key lookups. Datalevin can join those facts with native
data or another source in the same `d/q` call.

## Install

Add `org.clojars.huahaiy/datalevin-federation-duckdb` and `datalevin/datalevin`
at version `1.2.13`. See [Getting started](../README.md#getting-started) for
the JVM options.

## Try it from the checkout

Set up the repository and start a REPL with the optional DuckDB dependency.
[Checkout setup](../README.md#develop-from-a-checkout)

```sh
clojure -Sdeps '{:aliases {:repl {:main-opts ["-r"]}}}' -M:test:duckdb:repl
```

Create a table in a scratch DuckDB file such as `sales.duckdb` and close the
write connection before querying it with the adapter.

```sql
CREATE TABLE orders (id BIGINT PRIMARY KEY, title VARCHAR, amount DECIMAL(10, 2));
INSERT INTO orders VALUES (1, 'Starter kit', 12.50), (2, NULL, 8.00);
```

Discover the columns and primary key, choose the attributes to expose, and
pass the source into `d/q`.

```clojure
(require '[datalevin.core :as d]
         '[datalevin.federation.duckdb :as duckdb])

(def profile {:path "sales.duckdb" :compute-context-id :profiles/sales})
(def catalog (duckdb/discover profile ["main" "orders"]))
(def accepted
  (duckdb/accept-mapping catalog
    {:source-instance-id #uuid "9bb2c686-b0fd-4c75-80ae-ed0481d34db5"
     :relation-id :sales/orders
     :identity-attribute :order/id
     :attributes {:order/title "title" :order/amount "amount"}}))
(def orders (duckdb/source accepted profile))

(d/q '[:find ?title ?amount :in $orders ?id :where
       [$orders ?order :order/id ?id]
       [$orders ?order :order/title ?title]
       [$orders ?order :order/amount ?amount]]
     orders 1)
;; => #{["Starter kit" 12.50M]}
```

Allocate and keep a source UUID per database. To use a second table from the
same database in the same query, accept its own mapping using the same source
UUID and runtime profile. The mappings share a read-only transaction. To join
with a native database, include both in `:in` and bind a common business key.
[Mixed-source query syntax](../README.md#how-queries-use-sources)

## Mapping and query limits

- The identity attribute is the primary key value. For composite keys it is a
  tuple in declared key order. The first term of each fact is a typed entity
  reference, scoped to the source and table.
- Primary keys support signed integers, unsigned integers through `UINTEGER`,
  `VARCHAR`, `BOOLEAN`, and `UUID`. Mapped scalar columns can also use `FLOAT`,
  `DOUBLE`, and `DECIMAL`. SQL `NULL` produces no fact.
- `discover` performs catalog reads. `accept-mapping` and `source` only prepare
  metadata. Each query rechecks the primary key and mapped column metadata.
  Accept a fresh mapping after changing those definitions. Saved mappings use
  the provider keyword `:duckdb`. [Persisted definitions](../README.md#persisted-definitions)
- SQL handles column projection, non-null filtering, primary-key equality, and
  equality with a known attribute value of an integer, `VARCHAR`, `BOOLEAN`,
  `UUID`, or `DOUBLE` column. Results still follow Datalevin equality.
  Patterns on the same entity variable or constant become one SQL row access
  that reads all their columns. Comparisons with a constant (`<`, `<=`, `>`,
  `>=`, `=`, `in`) and `like` patterns also filter rows in SQL; ASCII string
  bounds compare with `COLLATE C`, and `LIKE` follows the column's collation.
  Datalevin still evaluates every predicate, and evaluates joins and other
  query clauses. Join planning uses the row count from DuckDB's catalog. A dependent lookup issues
  one prepared query for up to 256 keys. `d/explain` reports the selected access and actual
  cursor work with `{:run? true}`.
- `:max-row-bytes` defaults to 16 KiB and bounds the UTF-8 byte length of each
  selected `VARCHAR` value. Aggregates check contributing values even when
  the result contains only numbers. Use `:query-source :limits` for the batch,
  retained-memory, and request budgets. The request budget covers acquisition
  and statements. DuckDB manages its own native execution memory.
- Queries on one file share a read-only DuckDB instance, and each query reads
  from its own connection and snapshot. The instance stays open for `:idle-ms`
  (default 5000) after the last query ends. Use `0` to close it at once.
  Call `(duckdb/release! profile)` before writing to the locked file.
  An instance in use closes when its last query ends.
- The adapter checks file identity before reusing an instance. If you
  atomically replace the file at the same path, the next query reopens it.
  If the old instance still has active readers, they keep their snapshots.
  New queries fail with `:query-source/snapshot-lost` until those readers
  finish. Retry after they close. Use one path for the database and close
  any other DuckDB handles before replacement. On filesystems without file
  keys, the adapter disables idle caching and allows one session at a time.

Run the DuckDB integration tests against temporary local files.

```sh
clojure -M:test:duckdb datalevin.federation.duckdb-test
```
