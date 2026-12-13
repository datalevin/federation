# Query file data with Datalevin

File adapters let `d/q` read a verified export and join it to native Datalevin
data or another source. They use temporary disk snapshots and scan records in
bounded batches.

| What you have | How to query it |
| --- | --- |
| A small CSV that fits in memory | Parse it once with `d/read-csv` and pass typed rows to `d/q`. [CSV relation input](#query-a-small-csv-as-rows) |
| An EDN Lines export | Use the published `datalevin-federation-file` adapter. [EDN Lines example](#accept-and-query-an-export) |
| A CSV or JSON Lines export you want to read from disk | Use the published CSV or JSON Lines adapter. [CSV and JSON Lines examples](#query-csv-and-json-lines) |
| Application-owned `[entity attribute value]` facts | Use a Local source when you want to publish a reusable in-memory snapshot. [Local relations](../local/README.md) |

## Accept and query an export

Use the published `org.clojars.huahaiy/datalevin-federation-file` dependency from
the setup guide. You can paste the example into that REPL. Keep the source UUID
stable for your application and use a new export UUID for each capture. [Install and start a REPL](../README.md#getting-started)

```clojure
(require '[datalevin.core :as d]
         '[datalevin.federation.file :as export])

(def people-path
  (.getPath (doto (java.io.File/createTempFile "people-" ".ednl")
              (.deleteOnExit))))

(spit people-path
      (str (pr-str {:id 7 :name "Ada" :tags ["red" "red" nil "blue"]}) "\n"
           (pr-str {:id 8 :name "Grace" :tags ["red"]}) "\n")
      :encoding "UTF-8")

;; Allocate this UUID once for the external identity domain and persist it.
(def source-id #uuid "12345678-1111-4111-8111-123456789abc")

;; Explicit acceptance, including a new UUID for this captured export.
(def manifest (export/manifest people-path (random-uuid)))
(def accepted
  (export/accept-mapping
    {:relation-id :exports/people :source-instance-id source-id
     :domain :person :identity-epoch 0 :identity-attribute :export/row
     :scope {:id "people:all" :kind :full :parameters {}}
     :attributes
     {:person/id {:extraction {:shape :value :expression [:field :id]}
                  :type :long :cardinality :one :null :absent
                  :conversion {:version 1}}
      :person/name {:extraction {:shape :value :expression [:field :name]}
                    :type :string :cardinality :one :null :absent
                    :conversion {:version 1}}
      :person/tag {:extraction {:shape :elements :expression [:field :tags]}
                   :type :string :cardinality :many :null :absent
                   :conversion {:version 1}}}}
    manifest))

(def people
  (export/source accepted
    {:path people-path :compute-context-id :my-app/people-export}))

(d/q '[:find ?name ?tag :in $people :where
       [$people ?e :person/name ?name]
       [$people ?e :person/tag ?tag]]
     people)
;; => #{["Ada" "red"] ["Ada" "blue"] ["Grace" "red"]}
```

`manifest` computes a digest, counts records and bytes, and validates the file
format. Creating a source from an accepted mapping performs no I/O. The profile
supplies the file's location when a query runs.

## Join an export to native data

Join on the exported business ID `?id`. The native database is the first
argument to `d/q` and the file source is the second, matching `:in $ $people`.

```clojure
(let [conn (d/create-conn nil {:staff/person-id {:db/valueType :db.type/long}}
                          {:kv-opts {:inmemory? true}})]
  (try
    (d/transact! conn [{:staff/person-id 7 :staff/team "Research"}])
    (d/q '[:find ?name ?team
           :in $ $people
           :where [?staff :staff/person-id ?id]
                  [?staff :staff/team ?team]
                  [$people ?person :person/id ?id]
                  [$people ?person :person/name ?name]]
         @conn people)
    (finally
      (d/close conn))))
;; => #{["Ada" "Research"]}
```

## File format and mappings

Each UTF-8 line must contain exactly one EDN map. A final newline is optional
and CRLF is accepted. Blank lines, extra forms, invalid UTF-8, and unknown reader
tags are rejected. Standard EDN readers are used without application extensions
or evaluation. Values retain their EDN types; conversion version `1` performs
no numeric or string coercion.

`[:field key]` reads a string or keyword key. `[:path [key ...]]` traverses nested
maps: a missing or null parent contributes no fact, while a non-map parent is an
error. `[:record-ordinal]` is the record's position, for exports that have no id
field: data records count from `1`, as in [identity](#identity-and-refreshes),
or from `0` with `[:record-ordinal 0]`. A CSV header is not a record. Map it
with `:shape :value`, `:type :long`, `:cardinality :one`, and conversion
`{:version 1}`; every format accepts it. A position identifies a record only
within one capture: if a later export inserts or reorders lines, positions
shift, and the adapter cannot detect that. `:shape :elements` maps a collection to many values; duplicates and null
elements contribute no additional facts. Reference attributes declare the target
entity's domain and key types; the [release-triage example](../examples/README.md)
shows references shared with GitHub.

The mapping's `:scope` describes the accepted export. It does not filter rows or
apply a tenant boundary; create the intended export before accepting it.

| Manifest option | Default | Purpose |
| --- | --- | --- |
| `:max-record-bytes` | `16384` | Maximum bytes per record; configurable up to 1 MiB. |
| `:max-depth` | `32` | Maximum nesting depth; configurable up to 128. |
| `:max-bytes` | `1073741824` | Maximum bytes inspected. |
| `:check-active!` | unset | Callback for caller-controlled cancellation during inspection. |

Pass options as the third argument to `manifest`.

## Identity and refreshes

An entity key is `[export-token physical-record-ordinal]`, with ordinals starting
at `1`. The token combines the export UUID and content digest. Identical records
on separate lines are distinct entities. Moving or reopening the same accepted
export preserves identity; filtering does not renumber records.

A new capture uses a new UUID even if its bytes are identical. Row identities do
not carry across captures, and the adapter does not infer natural keys. Include
business identifiers as attributes when you need to join successive exports.

Save `accepted` using the [definition installer](../README.md#persisted-definitions)
with source provider `:file/export`. After `install/load-definitions`, pass the
saved relation's `:accepted` mapping to `export/source` with its runtime profile.
Refresh by accepting a new manifest and installing the replacement mapping with
the current definition version. Keep paths and streams outside saved definitions.

## Runtime configuration

Profiles require `:compute-context-id` and exactly one of `:path` or `:open-input`.
Use different context IDs for incompatible profiles; aliases can reuse the same
source object.

| Option | Purpose |
| --- | --- |
| `:path` | Path to the accepted export. |
| `:open-input` | Function receiving the acquisition request and returning an `InputStream`. |
| `:reopen` | `:many` by default; `:once` permits only one acquisition attempt. |
| `:spool-directory` | Existing directory for temporary snapshot copies; defaults to the system temporary directory. |
| `:statistics?` | Report exact scan counts, gathered while validating, to the planner. Defaults to `true`; `false` reports unknown counts. |

A custom opener must use the request's control to bound setup and return promptly.
The adapter owns and closes the returned stream; closing it must unblock reads.
The opener must clean up partial resources if it fails before returning. With
`:reopen :once`, a second query needs a new source/input, though scans within the
first query can replay its private copy.

## Snapshots and resource limits

Each query verifies the complete byte count, digest, record count, and mapped
values before publishing its private snapshot. A corrupt tail fails even if a
result limit would have skipped it. Later changes to the original file do not
affect the active snapshot; a subsequent query rejects changed contents until
you accept a new manifest. Aliases of the same source share one capture.

An export can be larger than the JVM heap. Allow disk space for a full temporary
copy per active query and source. Set `:spool-directory` in the source profile
to use an existing scratch directory. A selective filter or `:limit` still
requires the full copy and validation. Timeouts, cancellation, and query
completion remove private copies.

For a file over **1 GiB**, raise both limits to at least the file size. They
each default to 1 GiB and apply at different steps.

| Step | Limit | Example for a file up to 2 GiB |
| --- | --- | --- |
| Inspect the file | `:max-bytes` in the third argument to `manifest` | `{:max-bytes 2147483648}` |
| Run the query | `:spill-bytes` under `:query-source :limits` | Add `{:query-source {:limits {:spill-bytes 2147483648}}}` to the query map. |

Parser workspace, metadata, batches, and query intermediates use the separate
`:retained-bytes` budget. `d/q` materializes the final result, so use selective
queries and size the heap for the joins and results you expect.

`d/explain` reports scan work. `export/statistics` separately reports cumulative
acquisition attempts, bytes read, validated records, failures, and live copies,
without exposing paths or row values.

## Query CSV and JSON Lines

Add the entries for the formats you use under `:deps` alongside
`datalevin/datalevin` at `1.2.11`. The example below uses both adapters. Each
includes the shared file module as a dependency. [Dependency and JVM setup](../README.md#getting-started)

```edn
org.clojars.huahaiy/datalevin-federation-csv {:mvn/version "1.2.11"}
org.clojars.huahaiy/datalevin-federation-jsonl {:mvn/version "1.2.11"}
```

Start the REPL with `clojure -M:datalevin/jvm`. Both adapters use the same
`manifest`, `accept-mapping`, and `source` workflow as EDN Lines.

```clojure
(require '[datalevin.core :as d]
         '[datalevin.federation.csv :as csv]
         '[datalevin.federation.jsonl :as jsonl])

(defn example-file [suffix contents]
  (let [file (doto (java.io.File/createTempFile "people-" suffix)
               (.deleteOnExit))]
    (spit file contents :encoding "UTF-8")
    (.getPath file)))

(def csv-path (example-file ".csv" "name,age\nAda,37\n"))
(def jsonl-path (example-file ".jsonl" "{\"name\":\"Ada\",\"age\":37}\n"))

(defn field [name type]
  {:extraction {:shape :value :expression [:field name]}
   :type type :cardinality :one :null :absent :conversion {:version 1}})

(defn declaration [source-id]
  {:relation-id :exports/people :source-instance-id source-id
   :domain :person :identity-epoch 0 :identity-attribute :export/row
   :scope {:id "people:all" :kind :full :parameters {}}
   :attributes {:person/name (field "name" :string)
                :person/age (field "age" :long)}})

(def csv-people
  (csv/source
    (csv/accept-mapping (declaration (random-uuid))
                        (csv/manifest csv-path (random-uuid)))
    {:path csv-path :compute-context-id :app/people-csv}))

(def jsonl-people
  (jsonl/source
    (jsonl/accept-mapping (declaration (random-uuid))
                          (jsonl/manifest jsonl-path (random-uuid)))
    {:path jsonl-path :compute-context-id :app/people-jsonl}))

(def query '[:find ?name ?age :in $people :where
             [$people ?e :person/name ?name]
             [$people ?e :person/age ?age]])

(d/q query csv-people)   ;; => #{["Ada" 37]}
(d/q query jsonl-people) ;; => #{["Ada" 37]}
```

- **CSV** accepts an optional UTF-8 BOM, LF or CRLF, quoted commas and line
  breaks, and doubled quotes. Headers must be unique and nonblank. Every data
  record must have the same number of cells as the header. CSV maps scalar
  fields as `:string`, `:long`, `:bigint`, `:bigdec`, `:double`, `:float`,
  `:boolean`, `:uuid`, or `:instant`. Booleans use `true` or `false` and
  instants use ISO-8601. Empty cells yield absent facts by default. To keep
  empty strings for a `:string` field, use `:conversion {:version 1 :empty :keep}`.
- **JSON Lines** accepts one UTF-8 JSON object per line. Use string keys in
  `[:field "key"]` and `[:path ["parent" "child"]]`. Missing and null values
  produce absent facts. Use `:shape :elements` and `:cardinality :many` to map
  an array. Integers decode as longs or big integers and fractional or
  exponent-form numbers decode as big decimals. Mapped values must match
  their declared types. The reader rejects duplicate object keys and blank
  lines.

Both formats validate a disk-backed copy at query start and scan it in bounded
batches. Row identity is scoped to the accepted export. The first data record
has ordinal 1 in both formats. Persist a UUID per source and use a new export
UUID for each capture. Saved mappings use provider `:file/export`. See
[snapshot and resource limits](#snapshots-and-resource-limits).

## Query a small CSV as rows

Use this workflow for a small file you want to parse once and reuse across
queries, such as a dashboard input. It uses Datalevin core. For a `people.csv`
with header `name,age`, read the rows and convert `age` while the reader is open.

```clojure
(require '[clojure.java.io :as io]
         '[datalevin.core :as d])

(def rows
  (with-open [reader (io/reader "people.csv" :encoding "UTF-8")]
    (mapv (fn [[name age]] [name (Long/parseLong age)])
          (rest (d/read-csv reader)))))

(d/q '[:find ?name
       :in [[?name ?age]]
       :where [(>= ?age 18)]]
     rows)
;; => #{["Ada"]} if people.csv contains the row Ada,37
```
