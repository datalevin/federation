# Query SQLite tables

The SQLite adapter reads primary-key tables in a local SQLite database file.
Datalevin can scan columns, look up keys, and join SQLite facts with native
data or another source in the same `d/q` call.

## Install

Add `org.clojars.huahaiy/datalevin-federation-sqlite` and `datalevin/datalevin`
at version `1.2.13`. See [Getting started](../README.md#getting-started) for
the JVM options.

## Try it from the checkout

Start a REPL with the optional SQLite JDBC driver.
[Checkout setup](../README.md#develop-from-a-checkout)

```sh
clojure -Sdeps '{:aliases {:repl {:main-opts ["-r"]}}}' -M:test:sqlite:repl
```

Create `sales.sqlite` with this sample table, then close the setup connection.

```sql
CREATE TABLE orders (id INTEGER PRIMARY KEY, title TEXT, amount_cents INTEGER);
INSERT INTO orders VALUES (1, 'Starter kit', 1250), (2, NULL, 800);
```

Discover the table, choose the attributes to expose, and query it by key.

```clojure
(require '[datalevin.core :as d]
         '[datalevin.federation.sqlite :as sqlite])

(def profile {:path "sales.sqlite" :compute-context-id :profiles/sales})
(def accepted
  (sqlite/accept-mapping (sqlite/discover profile ["main" "orders"])
    {:source-instance-id #uuid "8617fa5f-6d3a-4eb8-9ea1-1fcd2b8bd1d2"
     :relation-id :sales/orders
     :identity-attribute :order/id
     :attributes {:order/title "title" :order/amount-cents "amount_cents"}}))
(def orders (sqlite/source accepted profile))

(d/q '[:find ?title ?cents :in $orders ?id :where
       [$orders ?order :order/id ?id]
       [$orders ?order :order/title ?title]
       [$orders ?order :order/amount-cents ?cents]]
     orders 1)
;; => #{["Starter kit" 1250]}
```

Allocate a stable source UUID per database. Tables from the same file can
share a read-only transaction by using the same source UUID and runtime
profile. Join with another source by binding a common key of the same type.
[Mixed-source query syntax](../README.md#how-queries-use-sources)

## Column types and keys

The adapter maps ordinary columns from tables in the `main` schema. It checks
the mapped columns and primary key again when a query opens the source.

| SQLite column affinity | Datalog value |
| --- | --- |
| INTEGER | `:long` |
| REAL | `:double` |
| TEXT | `:string` |
| BLOB | `:bytes` |

- SQL `NULL` in an attribute column yields no fact. A value with an incompatible
  storage class fails when read. Use integer cents for exact amounts.
- Keys use INTEGER, TEXT, or BLOB columns and must be non-null by schema.
  An ordinary `INTEGER PRIMARY KEY` rowid alias qualifies. So do suitable
  `STRICT` or `WITHOUT ROWID` tables and primary keys with explicit `NOT NULL`.
  Composite keys are returned as tuples in declaration order. [SQLite primary keys](https://www.sqlite.org/lang_createtable.html#the_primary_key)
- Ordinary tables do not enforce a key's storage class. A query fails when it
  reads a key or value of the wrong class; a lookup never selects one, so it
  can succeed on a table that also holds such rows. A `STRICT` table or a rowid
  alias rules them out in the schema.
- Key lookups and known attribute values (constants or bound inputs of type
  INTEGER, TEXT, BLOB, or REAL) are filtered in SQL, so an index on the column
  helps. Results still follow Datalevin equality even for columns with a
  SQLite collation such as `NOCASE`.
- Patterns on the same entity variable or constant become one SQL row access:
  `[?e :a ?x] [?e :b ?y]` reads both columns from one `SELECT`, requiring
  both to be non-null. Distinct entity variables and `_` entities stay
  separate accesses.
- Comparisons of an attribute with a constant (`<`, `<=`, `>`, `>=`, `=`,
  `in`) and `like` patterns also filter rows in SQL. Datalevin still evaluates
  each predicate, so SQL only narrows the rows read: integer and REAL bounds,
  ASCII string bounds compared with `COLLATE BINARY` in UTF-8 databases, and
  `LIKE`, which ignores ASCII case in SQLite.
- Join planning uses each table's row count. The count is taken when a query
  starts and reused until the database or its WAL file changes.
- Save mappings with the provider keyword `:sqlite`. Runtime profiles supply
  the path separately. Accept a fresh mapping after changing the mapped
  columns or primary key. [Persisted definitions](../README.md#persisted-definitions)

## Read limits

The adapter streams results in bounded batches. `:max-row-bytes` defaults to
16 KiB and bounds each selected TEXT or BLOB value before JDBC transfers it.
Use `:query-source :limits` for Datalevin's batch, retained-memory, and request
budgets. The request budget covers opening the connection and issuing SQLite
statements. A dependent lookup issues one statement for up to 256 keys. Use
`d/explain` with `{:run? true}` to inspect execution work.

Run the SQLite integration tests against temporary database files.

```sh
clojure -M:test:sqlite datalevin.federation.sqlite-test
```
