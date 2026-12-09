# datalevin-federation

Datalevin federation lets one Datalog query join native Datalevin data with
PostgreSQL, file exports, APIs, or application-owned data. Adapters map
external records to entities and attributes that `d/q` can read directly.

The published federation modules are available on Clojars at **1.2.11** for
embedded JVM applications. [Published modules](#modules)

## Getting started

Use Java 21 or newer and the Clojure CLI. Save this as `deps.edn` in a new
directory, or add the dependencies and alias to your existing project.

```edn
{:deps {datalevin/datalevin {:mvn/version "1.2.11"}
        org.clojars.huahaiy/datalevin-federation-file {:mvn/version "1.2.11"}}
 :aliases {:datalevin/jvm
           {:jvm-opts ["--add-opens=java.base/java.nio=ALL-UNNAMED"
                       "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
                       "--enable-native-access=ALL-UNNAMED"]}}}
```

```sh
clojure -M:datalevin/jvm
```

In the REPL, run the EDN Lines example to create a small file, query it, and
join it to native data. [Run your first query](file/README.md#accept-and-query-an-export)

Add the adapter dependencies you need alongside `datalevin/datalevin`. Keep
Datalevin and the adapters on matching versions. For Leiningen and other JVM
launchers, use the same JVM flags. [Modules](#modules) · [Datalevin runtime setup](https://datalevin.org/docs/28-installation-runtime)

## Data sources

| Source | Supported access |
| --- | --- |
| [PostgreSQL](postgres/README.md) | Tables with primary keys, views with declared keys, partitioned tables, and RLS-protected tables; eligible filters, joins, and aggregates execute in SQL. |
| [DuckDB](duckdb/README.md) | Read-only local tables with primary keys, streaming attribute scans, and key lookups. Available from the checkout. |
| [SQLite](sqlite/README.md) | Read-only local tables with primary keys, streaming attribute scans, and key lookups. Available from the checkout. |
| [`tech.ml.dataset`](tmd/README.md) | Typed columns from an in-memory dataset with caller-declared row keys. Available from the checkout. |
| [EDN Lines files](file/README.md) | Verified snapshots of exports, with scalar, collection, and reference attributes. |
| [CSV files](file/README.md#query-csv-and-json-lines) | Verified snapshots of headered UTF-8 CSV files, with typed scalar attributes. |
| [JSON Lines files](file/README.md#query-csv-and-json-lines) | Verified snapshots of UTF-8 JSON object files, with nested paths and collection attributes. |
| [GitHub](github/README.md) | Live issue and pull-request lookups by entity, repository/issue key, or issue number. |
| Native Datalevin | Pass databases directly to `d/q`; no adapter is needed. |
| [Local relations](local/README.md) | Application-owned `[entity attribute value]` facts with a declared schema. |

GitHub queries start from supplied issue or pull request keys. File sources
verify the full export before querying. The adapter guides detail the supported
values and access paths.

## How queries use sources

1. **Accept a mapping.** Choose the external fields to expose, their Datalog
   attribute names and types, and how entity identity works. Missing optional
   values contribute no facts. A collection mapping can expose multiple values
   for one attribute.
2. **Create a source.** Supply the accepted mapping and runtime options such as
   a file path, JDBC connection settings, or credentials. Save the mapping when
   you want to reopen it later. [Persisted definitions](#persisted-definitions)
3. **Pass sources to `d/q` in `:in` order.** Use `$` for the native database and
   a name such as `$orders` for an external source. An external clause has the
   form `[$orders ?order :order/id ?id]`. To join sources, bind a shared value
   such as `?id` on both sides. Use a mapped business key of the same type when
   sources have separate entity identities. [File-to-Datalevin join](file/README.md#join-an-export-to-native-data)

External attributes can participate in joins, aggregates, and supported Datalog
rules. A bound `not` or `not-join` can check for an absent fact. [Absence examples](postgres/README.md#nulls-and-absence)

## Join GitHub issues with local priorities

Add `org.clojars.huahaiy/datalevin-federation-github` at version `1.2.11` to
your dependencies. Declare the repository and fields you want to query, then
create a source with your runtime credentials. The source UUID identifies the
GitHub installation. Allocate and persist your own UUID for your application.

```clojure
(require '[datalevin.core :as d]
         '[datalevin.federation.github :as github])

(def accepted
  (github/accept-mapping
    {:relation-id :github/work-items
     :source-instance-id #uuid "b7bca594-d387-4a21-8cf4-60379ecb5098"
     :repository {:id 1296269 :owner "octocat" :name "Hello-World"}
     :attributes #{:github.issue/number :github.issue/title}}))

(def live
  (github/source accepted
    {:compute-context-id :profiles/github-hello-world
     :token (System/getenv "GITHUB_TOKEN")}))
```

Create a local priority record and join it with the live issue title. This
example stores the native database in `triage-db` under your working directory.

```clojure
(let [conn (d/get-conn "triage-db"
             {:triage/repository {:db/valueType :db.type/long}
              :triage/number {:db/valueType :db.type/long}
              :triage/priority {:db/valueType :db.type/long}})]
  (try
    (d/transact! conn [{:triage/repository 1296269
                       :triage/number 1
                       :triage/priority 10}])
    (d/q '{:find [?number ?priority ?title]
           :in [$ $github]
           :where [[?t :triage/repository 1296269]
                   [?t :triage/number ?number]
                   [?t :triage/priority ?priority]
                   [(>= ?priority 9)]
                   [$github ?issue :github.issue/number ?number]
                   [$github ?issue :github.issue/title ?title]]
           :timeout 30000
           :query-source {:consistency :best-effort
                          :limits {:external-requests 64 :batch-rows 32}}}
         @conn live)
    (finally
      (d/close conn))))
```

The native records supply issue numbers for GitHub lookups. Results contain
the issue number, local priority, and current GitHub title. [GitHub attributes and identity](github/README.md#attributes-and-identity)

## Persisted definitions

Save accepted mappings in your Datalevin database to reuse them after reopening
it. Runtime credentials, file paths, and client objects are supplied separately.
The following uses the `accepted` mapping and database from the example above:

```clojure
(require '[datalevin.federation.install :as install])

(let [conn (d/get-conn "triage-db")]
  (try
    (install/install!
      conn
      {:github
       {:datalevin/definition-kind :source
        :datalevin.federation/definition
        {:format-version 1
         :source-instance-id (:source-instance-id accepted)
         :provider :github/issues
         :profile :profiles/github-hello-world}}
       :github/work-items
       {:datalevin/definition-kind :relation
        :datalevin.federation/definition
        {:format-version 1 :source :github :accepted accepted}}}
      {:expected-versions {:github nil :github/work-items nil}})
    (finally
      (d/close conn))))

;; Later, reopen the database and reconstruct the source with runtime credentials.
(def reopened-source
  (let [conn (d/get-conn "triage-db")]
    (try
      (let [loaded (install/load-definitions conn)]
        (github/source
          (get-in loaded [:compiled :github/work-items :accepted])
          {:compute-context-id :profiles/github-hello-world
           :token (System/getenv "GITHUB_TOKEN")}))
      (finally
        (d/close conn)))))
```

For each definition, `nil` in `:expected-versions` means it must not already
exist. To update an existing definition, supply its current positive version
instead. Stale versions fail without overwriting newer definitions. Reopening
uses the saved identities and mappings without discovering a new schema.

## Read guarantees and limits

- GitHub reads are best-effort: separate requests can observe different updates.
  Local relations and accepted file exports provide snapshots. PostgreSQL
  mappings sharing a source and runtime profile use one read-only,
  repeatable-read transaction. Independent sources do not share an atomic
  snapshot.
- Views, partitioned parents, and RLS-protected PostgreSQL tables capture all
  mapped rows before querying. File queries copy and validate the entire
  accepted export. Allow for that startup work and memory or temporary storage.
- Use `:timeout` and `:query-source :limits` to bound work. Quota exhaustion,
  incomplete reads, and provider failures fail the query instead of returning
  partial results. GitHub and PostgreSQL requests are not automatically retried.
- Changed file contents or incompatible database schema changes require
  explicitly accepting a new mapping. Credentials, connections, and file paths
  are supplied at runtime.
- Live adapters support embedded JVM `d/q` and `d/explain`. External writes,
  remote execution of live adapters, native images, and language bindings are
  outside the supported scope.

Bind your Datalog query to `query` and pass the same source inputs to
`(d/explain {} query ...)` to inspect the selected access paths. Use
`(d/explain {:run? true} query ...)` to see actual execution metrics. Planning
can still acquire a source, including preparing a file snapshot. When a limit
error includes `:category`, it identifies which budget the query hit.

<a id="subprojects-and-releases"></a>

## Modules

All modules share Datalevin's release version, starting with `1.2.11`, and the
Maven group `org.clojars.huahaiy`:

| Artifact | Purpose |
| --- | --- |
| [datalevin-federation-core](https://clojars.org/org.clojars.huahaiy/datalevin-federation-core/versions/1.2.11) | Mappings, entity identities, and saved definitions. |
| [datalevin-federation-local](https://clojars.org/org.clojars.huahaiy/datalevin-federation-local/versions/1.2.11) | Application-owned fact sources. |
| [datalevin-federation-github](https://clojars.org/org.clojars.huahaiy/datalevin-federation-github/versions/1.2.11) | GitHub work-item lookups, including core. |
| [datalevin-federation-file](https://clojars.org/org.clojars.huahaiy/datalevin-federation-file/versions/1.2.11) | EDN Lines exports and shared file snapshot runtime, including core. |
| [datalevin-federation-csv](https://clojars.org/org.clojars.huahaiy/datalevin-federation-csv/versions/1.2.11) | Headered CSV exports with typed columns, including the file module. |
| [datalevin-federation-jsonl](https://clojars.org/org.clojars.huahaiy/datalevin-federation-jsonl/versions/1.2.11) | JSON Lines exports with nested fields and arrays, including the file module. |
| [datalevin-federation-postgres](https://clojars.org/org.clojars.huahaiy/datalevin-federation-postgres/versions/1.2.11) | PostgreSQL access, including core and the JDBC driver. |

Datalevin has Maven `provided` scope. Your application declares the Datalevin
runtime explicitly. Version 1.2.11 includes the relational query-source support
required by PostgreSQL.

## Guides

- Connect, map tables, query, and configure SQL delegation. [PostgreSQL](postgres/README.md)
- Map tables in a local database file and query them from Datalevin. [DuckDB](duckdb/README.md)
- Query SQLite files with typed column mappings. [SQLite](sqlite/README.md)
- Join columns from an existing dataset with native facts. [tech.ml.dataset](tmd/README.md)
- Map issues and pull requests and configure API lookups. [GitHub](github/README.md)
- Choose how to query file data, map exports, and size snapshot storage. [File queries](file/README.md)
- Query and refresh application-owned facts. [Local relations](local/README.md)
- Join native data, an export, and GitHub from a checkout. [Release-triage example](examples/README.md)

## Develop from a checkout

The root `deps.edn` uses a compatible Datalevin checkout at `../datalevin`. From
the federation checkout, compile Datalevin's Java classes and start a REPL
with the repository's JVM options.

```sh
cd ../datalevin
clojure -T:build compile-java
cd ../federation
clojure -Sdeps '{:aliases {:repl {:main-opts ["-r"]}}}' -M:test:repl
```

### Tests

From the federation checkout, run the database-free file suite or the release
triage fixture with no GitHub requests.

```sh
clojure -M:test:file
clojure -M:test:workflow
```

The full suite needs a disposable UTF-8 PostgreSQL database. Its integration
tests create and drop schemas and roles, so the test account needs permission
to do both.

```sh
POSTGRES_TEST_URL='jdbc:postgresql://localhost:5432/federation_test?user=postgres' clojure -M:test
```

## Benchmarks

- [Retail dashboard](#retail-dashboard) runs queries over SQLite, DuckDB, and
  `tech.ml.dataset`.
- [Split-source JOB](benchmarks/job/README.md#run-split-source-job) exercises
  the federation planner across two PostgreSQL sources.
- [JOB baselines](benchmarks/job/README.md) compare single-source execution
  with PostgreSQL, Trino, Drill, DuckDB, and Accio.

### Retail dashboard

The workload generates orders in SQLite, line items in DuckDB, and a product
catalog in a `tech.ml.dataset`. It measures paid orders by store, weekly
revenue by product category, and a single order's line items. The revenue
and detail queries join all three sources in one Datalog query.

Run from the checkout with Java 21 or newer. The runner creates and removes
its temporary database files.

```sh
clojure -M:duckdb:sqlite:tmd:dashboard-bench \
  '{:orders 128 :warmups 1 :samples 3}' benchmarks/job/.work/dashboard.edn
```

For a smoke run, use `{:orders 32 :warmups 0 :samples 1}` and a fresh output
path. Each result is checked against an independent calculation on the
generated records. The EDN report includes per-card latency, result counts
and digests, and an executed plan with cursor totals grouped by source and
input dependency. Fixture loading, source setup, and plan collection are
timed separately from query samples. Use `:explain? false` to skip plan
collection. For larger runs, the report records any query budget failures.
Set `:timeout-ms` and `:limits` to control those budgets.

Licensed under [EPL-2.0](LICENSE).
