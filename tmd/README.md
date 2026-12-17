# Query tech.ml.dataset data

Use the `tech.ml.dataset` adapter to query an application-owned dataset with
`d/q` and join its columns with native Datalevin facts or another source.
The adapter scans the mapped columns in bounded batches and looks up rows by
key through an index built when the source is created.

## Install

Add `org.clojars.huahaiy/datalevin-federation-tmd` and `datalevin/datalevin`
at version `1.2.13`. See [Getting started](../README.md#getting-started) for
the JVM options.

## Try it from the checkout

Start a REPL with the optional `tech.ml.dataset` dependency.
[Checkout setup](../README.md#develop-from-a-checkout)

```sh
clojure -Sdeps '{:aliases {:repl {:main-opts ["-r"]}}}' -M:test:tmd:repl
```

Declare the key columns and the types of the attributes you want to expose.
Pass the dataset itself in the runtime profile.

```clojure
(require '[datalevin.core :as d]
         '[datalevin.federation.tmd :as tmd]
         '[tech.v3.dataset :as ds])

(def dataset (ds/->dataset {:id [1 2 3]
                            :name ["Ada" "Grace" "Edsger"]
                            :score [12.5 nil 8.0]}))

(def accepted
  (tmd/accept-mapping
    {:source-instance-id #uuid "ca5731ef-0718-4640-a76c-4e0bb04fce79"
     :relation-id :analytics/people
     :identity-attribute :person/id
     :key [{:column :id :type :long}]
     :attributes {:person/name {:column :name :type :string}
                  :person/score {:column :score :type :double}}}))

(def people
  (tmd/source accepted {:dataset dataset :compute-context-id :app/people}))

(d/q '[:find ?name ?score :in $people :where
       [$people ?e :person/name ?name]
       [$people ?e :person/score ?score]]
     people)
;; => #{["Ada" 12.5] ["Edsger" 8.0]}
```

Use the identity attribute to join a dataset row to native records with the
same key and type. A composite key is returned as a tuple in declaration order.
[Mixed-source query syntax](../README.md#how-queries-use-sources)

## Keys, types, and snapshots

- Column names can be keywords or strings. Each key tuple must be unique and
  have a value in every key column. A missing or `nil` attribute cell produces
  no fact. [Dataset columns and missing values](https://techascent.github.io/tech.ml.dataset/columns-readers-and-datatypes.html)
- Declare logical types such as `:long`, `:double`, `:string`, `:boolean`,
  `:uuid`, and `:bytes`. Signed fixed-width integers can be used as `:long`;
  a `:uint64` column is rejected because it can exceed the `:long` range.
  For `:instant`, a `java.time.Instant` must have exact millisecond precision.
  Use `:data` for supported structured attribute values.
- `source` validates the keys and keeps a key-to-row index for entity and
  identity lookups. A single `:long` key uses a primitive map; other keys are
  indexed by their values, without building an entity reference per row
  (about 0.1 µs per row for a `:long` key, 0.2 µs for a string key). Query limits
  charge the index to each query. Cursors read the original dataset columns in
  batches and check attribute types as they read. Query
  batches own their values, including copies of mutable values like byte arrays.
- Patterns on the same entity variable or constant read one row for all their
  columns instead of joining separate scans. Join planning uses the dataset's
  exact row count.
- Two-argument predicates over the values a scan or lookup reads (`=`, `not=`,
  `<`, `<=`, `>`, `>=`, `like`, `not-like`, `in`, `not-in`) are tested on each
  row, with Datalevin's own predicate functions, before an entity reference or
  output row is built. Datalevin still applies every predicate to the results.
- Keep the dataset's backing data and missing-value masks stable and open while
  the source is in use. The application owns the dataset storage. Query limits
  account for adapter state and batches.
- Create a new source from the same accepted mapping to refresh the dataset.
  Keep the source UUID and key contract stable to preserve entity identity
  across refreshes. Use the same source object for aliases of one dataset view.
  Give distinct views different `:compute-context-id` values when querying
  them together.
- Saved mapping definitions use provider `:tech.ml.dataset`. Supply the dataset
  at runtime when reopening a mapping. [Persisted definitions](../README.md#persisted-definitions)

```sh
clojure -M:test:tmd datalevin.federation.tmd-test
```
