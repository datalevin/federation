# Developing federation adapters

This guide is for authors adding an external data source to Datalevin. It
describes embedded JVM execution with SPI revision **2** and accepted mapping
representation **2**, targeting Datalevin **1.2.13**. The SPI was introduced in
1.2.8; same-entity fusion and boxed-integer interoperability require 1.2.9. See
the [version compatibility table](../../datalevin/doc/query-source-spi.md#version-compatibility)
and develop against matching Datalevin and `datalevin-federation` builds.

Start here for implementation order and examples. The
[query-source SPI reference](../../datalevin/doc/query-source-spi.md)
is authoritative for current envelopes and semantics. The
[companion design](../federation.md) owns mapping and provider
behavior, and the [signoff report](../../datalevin/doc/measurements/federation-signoff-2026-10-24.md)
records the tested scope. Links into `../../datalevin` assume sibling checkouts.
See the [next source adapters](../federation.md#next-source-adapters) for
implementation priorities.
Datalevin 1.2.11 introduced the relational extensions used by PostgreSQL.
Use Datalevin 1.2.13 with the 1.2.13 PostgreSQL adapter.

## Choose the first supported access

An adapter exposes **mapped EAV facts**: entities, attributes, and values.
Applications pass a source explicitly through `:in` and query it with patterns
such as `[$orders ?order :order/amount ?amount]`. Core owns joins, predicates,
rules, aggregation, and result semantics. The adapter supplies ways to retrieve
those facts under an accepted scope and read guarantee.

Production adapters belong in this `datalevin-federation` project.
Datalevin core owns the SPI and native execution. Provider drivers, connections,
credentials, discovery, conversion, and mapping compilation belong on the
companion side; core must not acquire a dependency on a provider library.

Pick one useful access path and a real query that combines it with native facts:

| Provider capability | First implementation | Existing example |
| --- | --- | --- |
| Finite application-owned facts | Snapshot scans, then entity/value lookup | [Local source](../local/src/datalevin/federation/local.clj) |
| Immutable export | Verified snapshot acquisition and attribute scans | [EDN Lines adapter](../file/README.md), [implementation](../file/src/datalevin/federation/file.clj) |
| Keyed API | Entity lookup and supported key-value lookups | [GitHub adapter](../github/README.md), [implementation](../github/src/datalevin/federation/github.clj) |
| SQL database | Explicit accepted keys/types, a read transaction, bounded parameterized access | [PostgreSQL adapter](../postgres/README.md): read-only snapshots, scans, entity/value lookups, and scalar same-entity fusion |

A lookup-only adapter does not need to implement a scan. A scan-only adapter
can use input-free accesses. Both need the same lifecycle, ownership, and
completion contracts. Do not advertise an access merely because the backend
has a similarly named operation: its identity, equality, absence, and read
semantics must match the accepted mapping.

Start with alternatives covering one EAV pattern each. Core also accepts
[same-entity fusion](../../datalevin/doc/query-source-spi.md#same-entity-fusion)
when the adapter establishes equivalence to the EAV join. Single-pattern regions
use `:eav-structural-v1`; regions with fused candidates use `:eav-fusion-v1`.
The 1.2.9 [selection policy](../../datalevin/doc/query-source-spi.md#estimates-and-selection)
is structural: lookup priority, then wider coverage for the same first work
item and access kind, then stable tie-breaking. The matching development core
also ranks fresh `:rows`/`:rows-per-binding` estimates ahead of structural tie
breaks. The [PostgreSQL adapter](../postgres/README.md#planning-bounds-and-follow-up-priorities)
supplies session-owned catalog cardinalities acquired before planning. Estimates
may remain entirely unknown. Bounded complete-path lookahead compares
downstream fan-out. The current development core can also price cursor/request
latency and heuristic local processing when complete fresh time hints exist;
otherwise it retains cardinality ranking. Transfer-byte and index-aware backend
costs and joint costing of cardinality-changing native producers remain F5 work.
Remote execution of live adapters, native-image and language-binding entry
points, external writes, borrowed batches, and general aggregate/order/limit
delegation need separate contracts or conformance gates. Start with embedded
`d/q` and `d/explain`.

## Run a mapping before building transport

Use this workspace to exercise the logical boundary first. From the federation
project root, prepare the matching Datalevin checkout's Java classes, then start
a REPL with the adapter sources and workspace JVM options:

```sh
cd ../datalevin
clojure -T:build compile-java
cd ../federation
clojure -Sdeps '{:aliases {:repl {:main-opts ["-r"]}}}' -M:test:repl
```

The following complete example accepts a small order mapping, projects facts,
and joins them with a temporary native database. It performs no external
service requests. The UUID is a fixed example identity; a real installation
allocates and persists its own source identity once.

```clojure
(require '[datalevin.core :as d]
         '[datalevin.federation.entity-ref :as ref]
         '[datalevin.federation.local :as local]
         '[datalevin.federation.mapping :as mapping]
         '[datalevin.util :as u])

(def source-id #uuid "11111111-1111-4111-8111-111111111111")
(def order-type
  (mapping/entity-type ref/type-contract [source-id :order 0] [:long]))

(def accepted
  {:representation-version 2
   :relation-id :sales/orders
   :source-instance-id source-id
   :identity {:type order-type :attribute :order/id :scope :durable
              :extraction {:shape :key-tuple :expressions [[:field :id]]}}
   :attributes
   {:order/amount {:extraction {:shape :value :expression [:field :amount]}
                   :type :bigdec :cardinality :one :null :absent
                   :conversion {:version 1}}
    :order/tag {:extraction {:shape :elements :expression [:field :tags]}
                :type :string :cardinality :many :null :absent
                :conversion {:version 1}}}
   :scope {:id "orders:all" :kind :full :parameters {}}
   :completion {:domain :finite :extent :all-matches}
   :requirements {:fields [:id :amount :tags]}
   :dependencies {:provider {:name :example/orders :version 1}
                  :conversion-version 1}})

(def compiled (mapping/compile-logical-mapping accepted))
(def project (mapping/fact-projector compiled))

;; Provider code extracts and converts values before calling the projector.
;; The compiler records extraction expressions; it does not execute them.
(def records
  [{:id 101 :amount 75M :tags ["rush" "rush" nil "gift"]}
   {:id 102 :amount 20M :tags []}])
(def facts
  (into []
        (mapcat (fn [{:keys [id amount tags]}]
                  (project [id] {:order/amount amount :order/tag tags})))
        records))
(def orders
  (local/source (mapping/source-info accepted :example/orders-runtime) facts))

(def query
  '[:find ?id ?amount ?tag
    :in $ $orders
    :where [?priority :priority/order-id ?id]
           [$orders ?order :order/id ?id]
           [$orders ?order :order/amount ?amount]
           [$orders ?order :order/tag ?tag]])

(let [dir (str "/tmp/datalevin-adapter-guide-" (random-uuid))
      conn (d/create-conn dir
                         {:priority/order-id {:db/valueType :db.type/long}}
                         {:wal? false :background-sampling? false})]
  (try
    (d/transact! conn [{:priority/order-id 101}])
    (let [result (d/q query @conn orders)]
      (assert (= #{[101 75M "rush"] [101 75M "gift"]} result))
      ;; An eager EAV source gives an oracle for the same query.
      (assert (= (d/q query @conn facts) result))
      (prn result))
    (let [plan (d/explain {} query @conn orders)
          executed (d/explain {:run? true} query @conn orders)]
      (assert (seq (:sources plan)))
      (assert (= 2 (:result-rows executed))))
    (finally
      (d/close conn)
      (u/delete-files dir))))
```

Here `?order` is a nominal `EntityRef`, while `?id` is a long shared with the
native attribute. Two systems having numeric key `101` does not make their
entities equal. The repeated `"rush"` and null tag add no duplicate/null facts.
An empty tag collection has no `:order/tag` fact, so requiring that pattern also
tests existence even when its value is `_`.

The local adapter is useful for establishing expected semantics. A transport
adapter should acquire and stream its own bounded data; materializing the
entire backend outside the query ledger and wrapping it in `local/source` does
not establish bounded provider execution.

## Separate accepted metadata from runtime resources

Use this sequence:

```text
explicit inspection/discovery
  -> provider normalization -> accepted mapping representation 2
  -> compile-logical-mapping -> logical schema and fingerprints
  -> source-info + runtime profile -> caller-owned source
  -> query-owned session -> selected cursors -> owned batches
```

[The mapping compiler](../core/src/datalevin/federation/mapping.clj)
provides these boundaries:

| API | Responsibility |
| --- | --- |
| `normalize-column-mapping` | Turn declared column metadata into accepted representation 2. Other providers implement their own pure normalization. |
| `compile-logical-mapping` | Validate accepted metadata and derive logical contracts and fingerprints without I/O. |
| `fact-projector` | Prepare a projector once; pass an entity-key vector and already converted values keyed by logical attribute. Optional attribute selection bounds per-record work. |
| `source-info` | Produce a v2 EAV descriptor from accepted metadata and a runtime compute-context ID. |

**Narrow `:read-capabilities` to what the adapter can actually provide.**
`mapping/source-info` initially supplies all three read levels. GitHub replaces
that set with `#{:best-effort}`. Validate the final descriptor with
`datalevin.query.source/validate-source-info!`.

Define these decisions before transport work:

| Decision | Contract to establish |
| --- | --- |
| Identity | Stable source UUID, nominal domain, identity epoch, complete key types, and non-null unique entity keys. Preserve them across reopen; an unrelated system gets a different identity. |
| Keyless exports | Accept an export token and stable row locator. Filtering/batching must not renumber entities; a new capture does not imply continuity with old row identities. |
| References | Declare the complete target domain/type. Matching scalar key types alone do not create a reference or shared domain. |
| Cardinality | Enforce `:one` or `:many` claims over the logical relation. Combining individually single-valued mappings can invalidate a `:one` guarantee. |
| Absence | Missing/null values emit no fact. Many-valued mappings emit distinct non-null facts; independent attribute patterns form ordinary EAV join products. |
| Conversion | Make numeric, timestamp, string, binary, and reference conversion explicit and versioned. Values reaching the projector already have their exact accepted types. |
| Scope and completion | Fix tenant/repository/partition/view membership in accepted metadata. `:all-matches` means the entire finite accepted relation; `:declared-view` needs an explicit narrower membership definition. |

Physical extraction expressions and proof metadata stay provider-owned. The
descriptor's `:pattern-contract` and `:logical-schema` tell core what the facts
mean. Metadata validation checks structure; the adapter must establish and
enforce the guarantees against real provider data. In particular, a scope map
does not apply a tenant filter automatically.

Keep these identities distinct:

| Identifier | Meaning |
| --- | --- |
| `:source-instance-id` | Durable external identity/read domain. |
| `:compute-context-id` | Public identity of compatible runtime profiles/read contexts; never a credential or an alias invented to evade session sharing. |
| `:definition-id`, `:definition-fingerprint` | Accepted logical view and its semantic definition. |
| `:scope :id` | Accepted data scope, with immutable parameters included in the definition fingerprint. |
| `:session-id`, `:data-version` | One invocation's acquired session and, when available, an exact pinned data-view token. |
| `:region-id`, `:alternative-id` | Core planning region and a stable alternative within that source/region response. |

Use the shared fingerprint compiler. Mapping, conversion, domain, scope, or
completion changes require new accepted metadata and revalidation. Data changing
under the same definition is a separate event. A definition fingerprint is not
a freshness token; external queries bypass result caching.

Persist accepted definitions through the companion
[installer](../README.md#persisted-definitions), using expected
versions for conditional updates. Installer envelope format **1**, accepted
representation **2**, SPI revision **2**, and each definition's increasing
`:version` are separate numbers. Reopen from `load-definitions`, then provide a
runtime profile to the adapter constructor. Persist profile references, not
credentials, pools, clients, streams, or sessions. Refresh is explicit; execution
must not rediscover a different schema and silently adopt it.

## Implement the three protocol objects

Require [the public namespace](../../datalevin/src/datalevin/query/source.clj) as `spi`.
Implement `IQuerySource`, `IQuerySourceSession`, and `IQuerySourceCursor`.
There is no adapter registry or required core edit: requiring the adapter and
passing its source in `:in` activates the integration. Prefer the public helpers;
internal engine namespaces used by current reference implementations can change
between core builds and are not additional stable APIs.

| Object/method | Required behavior |
| --- | --- |
| Source: `-source-info` | Return immutable metadata. No discovery, authorization, acquisition, or provider I/O. |
| Source: `-open-session` | Authorize all captured logical views, establish the read context, and own acquisition resources. Clean up partial acquisition before throwing. |
| Source: `-plan-source` | Return alternatives for the supplied source/region without provider reads. Own plan handles and their captured clauses/constants in this session. |
| Session: `-session-info` | Report identity, revision/features, effective authorization identity, actual read guarantee, data version, consumption permissions, and request constraints. |
| Session: `-open-cursor` | Validate the selected handle, context, fingerprint, scope, region, and bindings; open only the selected access in the existing view. |
| Session: `-cancel-session!` | Signal blocked backend operations promptly; remain safe when cancellation races execution or close. |
| Session: `-close-session!` | Close remaining cursors, transactions, limiters, plans, and reservations idempotently. Leave caller-owned pools/source profiles open. |
| Cursor: `-next-batch!` | Return one owned batch within both requested row and byte caps. |
| Cursor: `-cursor-metrics` | Return cumulative bounded metrics, including after close, without blocking. |
| Cursor: `-close-cursor!` | Release cursor-owned resources idempotently; return `nil`. |

Core captures and validates descriptors, acquires all source groups, plans and
validates the complete query, then opens execution cursors. Aliases sharing a
physical source/context and compatible authorization/views share acquisition.
They do not get independent quotas or snapshots. The seven common context
fields are `:spi-version`, `:features`, `:query-id`, `:authorization`,
`:consistency`, `:control`, and `:limits`; retain and validate that captured
context through planning/opening.

Plan-only `d/explain` still acquires and authorizes sessions. It opens no
execution cursor, but acquisition can perform I/O, including verifying or
pinning an export. Test this distinction. Metadata and final metrics remain
readable after close; close/cancel methods return `nil`.

## Describe legal accesses, then execute them

Planning receives source-qualified clauses for one region, known scalar
`:bindings`, typed `:available-inputs`, and `:required-vars`. The last includes
join keys, residual inputs, and `:with`/rule-boundary variables, not just final
output. Return `{:alternatives [...]}` within `:max-alternatives`. If an access
is unavailable, omit it; core either finds complete coverage or rejects the
query as unsupported.

Every alternative includes these fields; see the
[v2 envelope](../../datalevin/doc/query-source-spi.md#access-alternatives) for exact shapes:

| Fields | Implementation rule |
| --- | --- |
| `:id`, `:plan` | Stable non-secret alternative ID; opaque session-owned handle carrying the captured execution plan. |
| `:covers`, `:prefilters` | Exact covered clause IDs and safe superset filters, all from this request's region. Leave unsupported predicates in core. |
| `:columns`, `:requires` | Ordered typed output columns and ordered unique required-input columns; include `:variable`, `:type`, and `:nullable?`. |
| `:access` | Ordinary `:kind` is `:entity-lookup`, `:value-lookup`, or `:attribute-enumeration`; `:anchor-clause` names an exactly covered EAV pattern. The optional regional-join protocol also admits dependent `:join` alternatives. |
| `:scope-id`, `:completion` | Captured scope ID and `:all-bindings`. |
| `:properties` | Honest `:replay`, `:ordering`, and `:blocking-state`; a consumption-group ID only when the session uses explicit groups. |
| `:constraints` | Positive `:max-binding-rows`, `:max-binding-bytes`, and `:max-request-binding-rows`. |
| `:estimate` | The complete input-free or dependent estimate shape, selected by whether `:requires` is empty. Use `nil` for unknown quantities and `:unknown` confidence/provenance. |
| `:explain` | Bounded public explanation metadata. Do not put SQL, tokens, paths, or raw keys here; current v2 output keeps provider labels private. |

Use the local adapter's `unknown-estimate` and alternative construction as
examples. Estimated zero means zero, not unknown. Cost metadata never proves
existence, uniqueness, completeness, or a legal input schedule.

The matching development core also exports binary `:like`/`:not-like` predicates
with semantics version 1. Their default escape is `!`, and argument order
matters. Options/custom escapes and scalar output bindings stay in core.
The [PostgreSQL prefilter implementation](../postgres/README.md#filter-and-relational-delegation)
shows a conservative SQL translation that keeps the original predicate as a
residual. Unsupported patterns must retain local behavior and errors.

The same core exports binary `:in`/`:not-in`. PostgreSQL delegates bounded text
membership inside relational plans, retaining unsupported collections locally.
For dependent joins across acquired aliases, implement `IQuerySourceJoinPlanning`
and follow the [regional join contract](../../datalevin/doc/query-source-spi.md#optional-regional-join-alternatives).
Coverage uses the original per-alias pattern IDs; all boundary inputs remain
explicit and typed, and all source descriptors require validation. The existing
cursor API and binding-ID association still handle delivery and fan-out.

Core lowers variable/wildcard attribute terms against the finite descriptor
domain; the adapter can implement fixed-attribute accesses. An undeclared
attribute has no facts. A declared attribute with no legal access is unsupported,
not empty. Entity/value lookup needs its anchor key from a constant, known
planning binding, or explicit `:requires`. An access cannot supply its own
required input or borrow a hidden variable from another branch/rule region.

Keep source, region, scope, handle, and fingerprint checks on cursor open.
Runtime binding values narrow the already selected plan; they do not authorize
replanning or new coverage. Initial demand is complete, unordered access;
the query's final limit does not authorize truncating a backend branch.

### Input-free and dependent cursors

The shape follows `:requires`, not the access name. A lookup whose key is a
planning constant can be input-free.

| | Input-free: `:requires []` | Dependent: nonempty `:requires` |
| --- | --- | --- |
| Open request | Omit `:bindings`. | Nonempty vector of `{:binding-id id :values [...]}` in required-column order. |
| Returned batch | Omit `:binding-ids`, even at exhaustion. | One requested binding ID per returned row, parallel to `:rows`. |
| Empty final batch | `:rows []`, `:exhausted? true`. | Also include `:binding-ids []`. |
| Empty input relation | No synthetic input is needed for a scan. | Core opens no cursor. |

Core deduplicates typed keys using query-key equality and retains every outer
witness. The adapter returns matches for each requested ID; core restores
outer multiplicity before projection and aggregation. Do not infer association
from row order, renumber IDs, emit placeholder rows for missing keys, or collapse
identical rows belonging to different IDs.

Core applies both query and alternative binding row/byte limits. The provider
may split a legal input batch further at `:max-request-binding-rows`. Each split,
page, and retry is a separate actual request. All matches for every binding must
be delivered before successful exhaustion. One missing ID is not proof of no
match until the access completes.

### Completion is part of correctness

Follow pagination to completion within the accepted scope. An unavailable next
page, truncation, service cap, or ambiguous missing-key response must fail with
`:query-source/incomplete`; it cannot become an empty result or successful final
batch. A deliberately capped/search view needs an explicitly accepted
`:declared-view` with its membership, ordering, and cap semantics.

The final batch has `:exhausted? true` and may contain rows. Empty non-final
batches and `nil` exhaustion are invalid. On a query early stop, close resources
without claiming complete source observation. GitHub's treatment of an ambiguous
404 and the file adapter's rejection of corrupt export tails are useful examples.

## Keep read guarantees and replay separate

| Declaration | Promise |
| --- | --- |
| `:snapshot` | One pinned logical view across the group's fragments, pages, binding batches, and permitted repeated reads. |
| `:statement` | One logical view for an entire cursor, including its internal requests and pages; later opens may differ. |
| `:best-effort` | Complete declared access without a stable-view promise, even within a cursor. |
| `:replay :identical` | Same logical row multiset for the same alternative, scope, and typed keys in this session, allowing ID renaming. |
| `:replay :unstable` | No identical-repeat promise. |
| `:consumption {:opens :many :max-open-cursors 1}` | Repeated opens permitted, at most one live cursor. |
| `:consumption {:opens :once :max-open-cursors 1}` | One open attempt for the session's shared resource, including failed attempts. |

The query defaults to `:snapshot`. A weaker provider needs an explicit caller
override; for example, this is a query-options fragment for a `$api` alias:

```clojure
{:query-source {:sources {'$api {:consistency :best-effort}}}}
```

Core takes the strongest requested minimum across aliases in one physical
group. Never silently downgrade or change compute-context IDs to bypass it.
Per-source snapshots do not promise a global snapshot across independent systems.
Statement/best-effort sessions report `:data-version nil`; a snapshot token is
optional, but when supplied it must identify the exact pinned view.

Replay does not grant another open or a stronger read guarantee. One snapshot
per HTTP page does not establish statement consistency for the cursor. Separate
consumption groups are only for independent resources in a session;
attributes and aliases of one stream share the same budget. A one-shot dependent
access must fit all needed keys in its one legal open or have a separately
admitted complete alternative. Do not rely on automatic spooling to make an
otherwise illegal plan work; the current structural bridge adds no implicit
replay/spool.

## Bound memory, requests, and cancellation

Use the invocation's `:control` for all query-owned work, including acquisition,
plans, response decoding, batches, and spill files. Reserve before allocation or
owned copying, release on every failure path, and transfer batch ownership only
once. A batch's public shape is:

```text
{:columns <selected output columns>
 :rows <owned fixed-arity vectors>
 :row-count <number of rows>
 :byte-count <conservative retained charge>
 :reservation <live query reservation>
 :exhausted? <boolean>
 ;; Dependent access only:
 :binding-ids <one requested ID per row>}
```

Use `spi/batch-charge-bytes` with two arguments for input-free batches and three
for dependent batches. It measures retained values/containers, not wire bytes.
The reservation covers the batch charge and one `:in-flight-batches` slot.
Both `:max-rows` and `:max-bytes` supplied to `-next-batch!` are hard caps; a
single oversized row fails. Empty final batches can still have a nonzero charge.
The local and file cursors demonstrate sizing/reserving a bounded window before
copying; computing a charge after unbounded allocation is too late.

Returned values survive subsequent advances and cursor/session close. Detach
mutable arrays, slices, and reusable driver buffers. Do not return lazy rows,
JDBC buffers, native pointers, or borrowed Arrow memory. Custom logical values
implement `datalevin.query.source.value/IQuerySourceValue` with complete nominal
type and conservative retained-size reporting. Reuse the companion `EntityRef`
implementation and its identity fixtures rather than introducing another
reference equality scheme.

Once a batch is transferred, core owns its reservation. Cursor/session cleanup
releases only resources still owned by the provider. Plans, decoder scratch,
pending rows, and retained backing storage need their own accounted lifetimes.

For backend requests, create **one** `spi/request-limiter` per session using its
control and `:request-constraints`. Share it across acquisition, aliases,
cursors, and consumption groups. Each actual request follows this pattern
(`limiter` and `fetch-page!` are adapter-owned values):

```clojure
(with-open [permit (spi/acquire-request! limiter)]
  (fetch-page!))
```

Closing the permit releases concurrency; it does not refund the cumulative
request count or rolling-rate history. A retry acquires another permit and
must preserve the acquired view. Close the limiter at session cleanup. Limits
shared across independent queries remain provider-owned.

Call `spi/check-active!` during bounded loops and use `spi/remaining-time-ms`
to constrain transport timeouts. Register prompt cancellation before blocking
connection checkout, acquisition, or reads. Cancellation must be able to unblock
the backend without waiting for the execution thread's lock. Unregister on
cleanup, tolerate an already-dispatched callback, and make close/cancel
idempotent. Core cannot clean up a partially built session or cursor that the
provider never returned.

## Make failures and work visible

Use redacted `ex-info` data with the appropriate category:

| Category | Typical cause |
| --- | --- |
| `:query-source/version` | Mismatched SPI revision. |
| `:query-source/unsupported` | No complete legal access, unsupported read requirement, or required feature. |
| `:query-source/invalid` | Malformed envelope, bad binding association, violated type/cardinality guarantee, or foreign plan handle. |
| `:query-source/unauthorized` | Access cannot be authorized. |
| `:query-source/stale-definition` | Captured mapping/identity no longer matches the provider. |
| `:query-source/snapshot-lost` | Acquired view cannot be maintained. |
| `:query-source/incomplete` | Known missing page, truncation, or uncertifiable absence. |
| `:query-source/limit` | A hard query/provider bound was exceeded. |
| `:query-source/cancelled`, `:query/timeout` | Cancellation or the existing query timeout. |
| `:query-source/provider` | Other provider failure. |

Preserve the primary error through cleanup. Avoid secrets in messages, causes,
identifiers, annotations, and metrics; core applies its own structural redaction.
Report cumulative cursor `:batches`, `:rows`, `:charged-bytes`, `:read-rows`,
`:read-bytes`, `:external-requests`, and `:elapsed-ns`. Unknown physical work is
`nil`. Count acquisition separately from cursor execution and estimates
separately from actual work.

If filtered cardinalities require extra external requests, implement the optional
`IQuerySourceEstimation` protocol described in the
[SPI reference](../../datalevin/doc/query-source-spi.md#estimates-and-selection).
Quote request and elapsed costs without I/O, using already acquired metadata.
The core admits preparation against a fraction of current fetch work and shared
time/request caps. Perform admitted read-only probes before pure `-plan-source`,
using the session's existing limiter and ledger. Keep only charged advisory
metadata and support baseline planning when probing is skipped. Explanations
report the region's actual estimation requests and time separately from cursors.

Use both plan-only and executed `d/explain` to check selected access, region
coverage, required inputs, requested/actual consistency, and cursor metrics.
Executed rows count what the cursor delivered, which can exceed the final query
result count. Never present a failed query as a successful partial explanation.

## Test the advertised contract

Use the real public `d/q`/`d/explain` path and complete eager EAV facts as an
oracle. Build expected facts independently enough to catch extraction and
conversion mistakes; reusing a faulty projector on both sides cannot test that
projector. For binary/custom values and multiplicity, use shared query-key-aware
comparisons rather than ordinary Clojure sets/frequency maps.

Core's [conformance support](../../datalevin/test-src/datalevin/query/source/conformance.clj)
has `mapped-scan-semantics!` and `mapped-lookup-semantics!`, accepting a reusable
source, complete eager facts, and an attribute-role map (`:identity`, `:value`,
`:many`, optional `:reference`). Select the gate matching the advertised access.
The [mapped conformance suite](../../datalevin/test-src/datalevin/query/source/mapped_conformance.clj)
and [local integration](../local/test/datalevin/federation/local_conformance_test.clj)
show constructor-based coverage for controlled fixtures. These namespaces are
test support, not runtime dependencies. Include `../datalevin/test-src` only on
the test classpath.

Before calling an adapter ready, retain evidence for these cases:

- **Logical mapping:** reopen preserves identity; unrelated domains stay distinct;
  scalar/composite keys, references, missing values, duplicate many-values, and
  independent attribute products behave correctly. Definition changes alter the
  appropriate fingerprints.
- **Public queries:** scans or seeded lookups, native joins, aliases, ordinary
  inputs, repeated witnesses, `:with`/aggregates, and supported rules match eager
  execution. Variable attributes lower correctly; unsupported plans reject.
- **Dependent access:** empty input, zero matches, reordered output IDs, multiple
  rows per ID, binding row/byte splits, and oversized keys. No hidden repeated
  unstable reads after key deduplication.
- **Provider behavior:** real file/SQL/HTTP fixtures exercise authentication,
  drift, pagination, retries where offered, and corrupt/truncated responses.
  Check actual request counts, including acquisition and retry attempts.
- **Read/lifecycle:** same-source aliases share acquisition and limits; weaker
  reads reject stronger minima; lost views fail; one-shot permissions survive
  failures; cancellation unblocks acquisition and reads; success, early stop,
  failure, and repeated close release resources.
- **Ownership/bounds:** returned data remains valid after producer mutation and
  close; oversized values fail; memory/spill reservations return to zero after
  cleanup, excluding cumulative request counts. Include empty final batches.
- **Explain/redaction:** plan-only opens no execution cursor; executed metrics
  match events; credentials, raw bindings, provider plans, and causes stay private.
- **Persistence/package:** saved definitions reload after reopen/restore with a
  separately supplied profile; the independent adapter artifact builds with its
  declared dependencies.

Pass transports, openers, and fixture options explicitly. Repository tests use
direct linking; do not redefine Vars with `with-redefs` or `with-redefs-fn`.
Keep provider tests in the companion subproject, core smoke tests in Datalevin,
and broad engine regressions in `../dtlvtest`.

From the companion workspace, these existing checks provide a starting point:

```sh
clojure -M:test:core
clojure -M:test:local
clojure -M:test:file
clojure -M:test:github
clojure -M:test
```

The local transport matrix needs `sqlite3` and a temporary loopback HTTP port;
these commands use deterministic fixtures, not live external services. Add a
new subproject to the workspace test runner and its own isolated test alias.
When core routing/planning changes, also run the relevant core/sibling suites
and the [native execution performance gate](../../datalevin/doc/query-source-spi.md#13-native-execution-isolation-and-performance).
Native-only queries must retain their direct execution path without federation
planning or runtime allocation.

## Package the adapter and document its limits

Follow the companion [subproject layout](../README.md#subprojects-and-releases):
`<adapter>/project.clj`, `src/datalevin/federation/...`, `test/...`, and a README.
Use `org.clojars.huahaiy/datalevin-federation-<adapter>` as the artifact name.
Each subproject owns its provider dependencies. Starting with 1.2.11, all
federation modules use the same release version as Datalevin. Depend explicitly
on the matching companion `core` when using mapping APIs; Datalevin has Maven
`provided` scope and the application supplies the matching runtime. The
workspace uses the sibling checkout; do not assume a released dependency has
every capability described by the current checkout. Consult the core reference's
[version compatibility table](../../datalevin/doc/query-source-spi.md#version-compatibility)
and verify the declared release dependency before publishing.

Build and test the independent artifact with `lein test` and `lein jar` from
its subproject using the companion's documented checkout setup. Its README
should give a runnable native-join example and state:

- Accepted entities, keys/domains, attributes, conversions, and scope.
- Offered access paths, required seeds, and unsupported operations.
- Actual consistency, replay/open permissions, and missing-key policy.
- Pagination/completion rules, request/batch caps, retry behavior, and resource
  ownership, including acquisition work.
- Installation/reopen workflow, runtime profile options, compatible core
  versions, fixture/live validation commands, and measured limitations.

Deliver a bounded, tested access with accurate claims first. Broader access,
fusion, and cost calibration can then build on that contract.
