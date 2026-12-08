# Query application-owned facts

Use a Local relation when an application already holds `[entity attribute value]`
facts in memory and needs to expose them as a typed source. A query sees one
immutable version of the facts. For ordinary tabular rows, you can pass them
straight to `d/q` as a relation input. [CSV relation input example](../file/README.md#query-a-small-csv-as-rows)

Add `org.clojars.huahaiy/datalevin-federation-local` at version `1.2.11` alongside
Datalevin. [Dependency and JVM setup](../README.md#getting-started)

## Create and query a source

This example maps product IDs to prices in cents. The descriptor fixes which
attributes and types the source exposes. `:source-instance-id` identifies the
source, and `:definition-fingerprint` identifies its schema version.

```clojure
(require '[datalevin.core :as d]
         '[datalevin.federation.local :as local])

(def descriptor
  {:spi-versions #{2}
   :features #{} :required-features #{}
   :source-instance-id (random-uuid)
   :compute-context-id :shop/prices
   :definition-id :shop/prices
   :definition-fingerprint "shop:prices:v1"
   :pattern-contract {:kind :eav
                      :attributes {:price/cents {:entity-type :long :value-type :long}}}
   :logical-schema {:domains {:shop/product {:entity-type :long}}
                    :attributes {:price/cents {:entity-domain :shop/product
                                                :reference-domain nil
                                                :cardinality :one
                                                :absence :no-fact}}}
   :scope {:id "shop:prices" :kind :full :parameters {}}
   :completion {:domain :finite :extent :all-matches}
   :read-capabilities #{:snapshot :statement :best-effort}})

(def prices (local/source descriptor [[101 :price/cents 250]
                                     [102 :price/cents 425]]))

(def query '[:find ?cents .
             :in $prices ?id
             :where [$prices ?id :price/cents ?cents]])

(d/q query prices 101)
;; => 250

(local/replace-rows! prices [[101 :price/cents 300]
                            [102 :price/cents 425]])

(d/q query prices 101)
;; => 300
```

Supply a vector of fact vectors and make sure it matches the declared types and
cardinality. Omit absent facts. `replace-rows!` publishes a new snapshot with
the same schema. Queries already using the previous version can finish on it.
For a schema change, build a new descriptor and source.

Local relations retain the facts in memory. Each query accounts for the pinned
facts against its `:retained-bytes` budget. For data larger than memory, use a
disk-backed file source. [File snapshot limits](../file/README.md#snapshots-and-resource-limits)
