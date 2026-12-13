(ns datalevin.federation.tmd
  "Columnar tech.ml.dataset snapshots for Datalevin queries."
  (:require
   [clojure.string :as str]
   [datalevin.built-ins :as bi]
   [datalevin.federation.mapping :as mapping]
   [datalevin.federation.pattern :as pattern]
   [datalevin.federation.tmd.mapping :as tm :refer [ensure! fail!]]
   [datalevin.federation.tmd.snapshot :as snapshot]
   [datalevin.query.source :as spi]
   [datalevin.query.source.value :as value])
  (:import
   [java.util UUID]
   [org.eclipse.collections.impl.list.mutable.primitive IntArrayList]))

(def accept-mapping
  "Accept a declared dataset key and column mappings without reading data."
  tm/accept-mapping)

(def ^:private constraints
  {:max-binding-rows 256
   :max-binding-bytes 262144
   :max-request-binding-rows 256})
(def ^:private request-constraints {:max-concurrent-requests 1 :rate-limit nil})
(def ^:private context-keys
  [:control :query-id :spi-version :features :authorization :consistency
   :limits])
(def ^:private route-keys [:region-id :source-symbol :scope-id])

(defn- unknown-estimate
  [dependent?]
  (assoc (zipmap (if dependent?
                   [:startup-ns :per-binding-ns :rows-per-binding :row-bytes
                    :requests-per-open
                    :requests-per-binding :transfer-bytes-per-binding
                    :peak-retained-bytes]
                   [:startup-ns :run-ns :rows :row-bytes :requests-per-open
                    :transfer-bytes :peak-retained-bytes])
                 (repeat nil))
         :confidence :unknown
         :provenance
         {:kind :unknown :id nil :observed-at-ms nil :valid-for-ms nil}))

(def ^:private selectivity
  {:= 0.05 :in 0.05 :< 0.33 :<= 0.33 :> 0.33 :>= 0.33 :like 0.25})

(defn- estimate
  "The dataset's row count is exact. A key lookup returns at most one row; a
  known non-key value or a prefilter keeps the textbook fraction of a scan:
  a twentieth for an equality, a third for a range, a quarter for a LIKE.
  Correlated filters are not multiplied; the most selective one decides."
  [{:keys [kind requires clauses bindings predicates]} identity-attribute rows]
  ;; An index lookup finds the rows of one value: a twentieth, as a filter.
  (let [dependent? (boolean (seq requires))
        filtered   (reduce
                     min
                     1.0
                     (concat
                       (keep (fn [{:keys [terms attribute]}]
                               (let [[tag x] (nth terms 2)]
                                 (when (and (not= attribute identity-attribute)
                                            (or (= :const tag)
                                                (and (= :var tag)
                                                     (contains? bindings x))))
                                   (:= selectivity))))
                             clauses)
                       (keep #(selectivity (:operator %)) predicates)))
        [n kind confidence] (cond (= :index-lookup kind)
                                  [(* filtered (double rows)) :heuristic :low]
                                  (not= :attribute-enumeration kind)
                                  [(min 1.0 (double rows)) :statistics :medium]
                                  (< filtered 1.0) [(* filtered (double rows))
                                                    :heuristic :low]
                                  :else [(double rows) :exact :high])]
    (assoc (unknown-estimate dependent?)
           (if dependent? :rows-per-binding :rows)
           n
           :confidence confidence
           :provenance {:kind kind
                        :id "tmd-dataset-rows-v1"
                        ;; The application keeps the captured dataset
                        ;; unchanged.
                        :observed-at-ms (System/currentTimeMillis)
                        :valid-for-ms nil})))

(defn- throttled
  "A check that runs f on every nth call, so a scan checks cancellation per
  stretch of rows or values rather than per value."
  [^long n f]
  (let [calls (long-array 1)]
    (fn
      ([]
       (let [i (inc (aget calls 0))]
         (aset calls 0 i)
         (when (zero? (rem i n)) (f))))
      ([_]
       (let [i (inc (aget calls 0))]
         (aset calls 0 i)
         (when (zero? (rem i n)) (f)))))))

(defn- active!
  [state control]
  (spi/check-active! control)
  (when (:cancelled? @state) (fail! :query-source/cancelled :execution))
  (when (:closed? @state) (fail! :query-source/invalid :execution)))

(defn- term-columns
  [descriptor attribute]
  (let [{:keys [entity-type value-type] :as types}
        (get-in descriptor [:pattern-contract :attributes attribute])]
    (when-not types (fail! :query-source/unsupported :planning))
    (mapv #(hash-map :type % :nullable? false)
          [entity-type :keyword value-type])))

(defn- output-columns
  "Output columns of the covered clauses, each variable once."
  [clauses]
  (reduce (fn [result {:keys [terms types]}]
            (reduce (fn [result [[tag variable] column]]
                      (if (and (= :var tag)
                               (not-any? #(= variable (:variable %)) result))
                        (conj result (assoc column :variable variable))
                        result))
                    result
                    (map vector terms types)))
          []
          clauses))

(def ^:private predicate-fns
  "Core's own predicate functions, so a row the adapter drops is one core
  would drop."
  {:= bi/=
   :not= bi/not=
   :< bi/<
   :<= bi/<=
   :> bi/>
   :>= bi/>=
   :like bi/like
   :not-like bi/not-like
   :in bi/in
   :not-in bi/not-in})

(defn- unit-predicates
  "Binary predicates over values the covered clauses project, evaluated on
  each row before it is emitted. Core keeps them as residuals."
  [request clauses]
  (let [values (into #{}
                     (keep (fn [{:keys [terms]}]
                             (let [[tag v] (nth terms 2)]
                               (when (= :var tag) v))))
                     clauses)]
    (into []
          (keep (fn [{:keys [id kind operator args semantics-version]}]
                  (when (and (= :predicate kind)
                             (= 1 semantics-version)
                             (predicate-fns operator)
                             (= 2 (count args))
                             (some #(= :var (first %)) args)
                             (every? (fn [[tag v]]
                                       (or (= :const tag)
                                           (and (= :var tag)
                                                (contains? values v))))
                                     args))
                    {:id id :operator operator :args args})))
          (:clauses request))))

(defn- predicate-test
  "A row test that is false only when core's predicate is falsy. An argument
  core would reject keeps the row: core may never evaluate the predicate on
  it, and otherwise reports the error itself."
  [{:keys [operator args]}]
  (let [[[ta a] [tb b]] args
        f   (predicate-fns operator)
        f   (cond (and (#{:in :not-in} operator)
                       (= :const tb)
                       (coll? b)
                       (not (map? b)))
                  ;; The set core builds per call, built once.
                  (let [s (set b)]
                    (if (= :in operator)
                      (fn [x _] (s x))
                      (fn [x _] (not (s x)))))
                  (and (#{:like :not-like} operator)
                       (= :const tb))
                  ;; The matcher core looks up per call, compiled once.
                  (if-let [m (try (bi/like-matcher b nil (= :not-like operator))
                                  (catch Exception _ nil))]
                    (fn [x _] (m x))
                    f)
                  :else f)
        arg (fn [tag x] (if (= :const tag) (constantly x) #(get % x)))
        ga  (arg ta a)
        gb  (arg tb b)]
    (fn [bound]
      (try (boolean (f (ga bound) (gb bound)))
           (catch Exception _ true)
           (catch AssertionError _ true)))))

(defn- constant-lookup-safe?
  "Whether strict query-key index equality coincides with the equivalence
  pattern constants use, for the key types of a lookup column. A constant
  identity lookup returns at most one strict row, so unsafe key types
  (decimal scale, signed zeros) keep the scan, which finds every
  equivalent row. Bound and dependent lookups are strict in core as
  well, so they need no restriction."
  [type]
  (let [types (case (:kind type)
                :custom (get-in type [:parameters :key-types])
                :tuple (:elements type)
                [type])]
    (and (seq types)
         (every? snapshot/indexable-types types))))

(defn- lookup
  "A key lookup through the term, when a constant, planning binding, or
  dependent input supplies its value."
  [request term column kind]
  (let [[tag x] term
        known?  (or (= :const tag)
                    (and (= :var tag)
                         (contains? (:bindings request) x)))
        known   (if (= :const tag) x (get (:bindings request) x))
        input   (assoc column :variable x)]
    (cond (and known?
               (or (not= :const tag)
                   (constant-lookup-safe? (:type column)))
               (value/matches-type? (:type column) known))
          {:kind kind :key-value known :requires []}
          (and (= :var tag)
               (not known?)
               (some #{input} (:available-inputs request)))
          {:kind kind :requires [input]})))

(defn- unit-plans
  "Alternatives over one clause set: a scan, an entity lookup, a value lookup
  on each identity pattern, and an index lookup on each other pattern of an
  indexable type. The first clause anchors the scan."
  [descriptor identity-attribute indexed? request patterns]
  (let [clauses (mapv (fn [{:keys [id terms]}]
                        (let [attribute (second (nth terms 1))]
                          {:id id
                           :terms terms
                           :attribute attribute
                           :types (term-columns descriptor attribute)}))
                      patterns)
        anchor  (first clauses)
        base    (merge (select-keys request (conj route-keys :bindings))
                       {:clauses clauses
                        :columns (output-columns clauses)
                        :predicates (unit-predicates request clauses)})
        suffix  (str/join "-" (map :id clauses))]
    (into []
          (comp (filter first)
                (map (fn [[path {:keys [id terms]}]]
                       (merge base
                              path
                              {:anchor id
                               :terms terms
                               :id (keyword (str "dataset-"
                                                 (name (:kind path))
                                                 (when (#{:index-lookup
                                                          :value-lookup}
                                                         (:kind path))
                                                   (str "-" id)))
                                            suffix)}))))
          (concat [[{:kind :attribute-enumeration :requires []} anchor]
                   [(lookup request
                            (first (:terms anchor))
                            (first (:types anchor))
                            :entity-lookup) anchor]]
                  (for [{:keys [terms types attribute] :as clause} clauses
                        :when (or (= attribute identity-attribute)
                                  (indexed? attribute))]
                    [(lookup request
                             (nth terms 2)
                             (nth types 2)
                             (if (= attribute identity-attribute)
                               :value-lookup
                               :index-lookup)) clause])))))

(defn- plans
  "Fused alternatives for patterns sharing an entity variable or constant,
  then single-pattern ones, within the response cap. Keys are unique and each
  attribute is one column, so a row has one value per attribute and fusing is
  the join. A scan of every unit that partitions the patterns stays, so a
  schedule always exists."
  [descriptor identity-attribute indexed? request]
  (let [patterns (filterv #(= :pattern (:kind %)) (:clauses request))
        fused (->> patterns
                   (remove #(= :ignore (ffirst (:terms %))))
                   (group-by #(first (:terms %)))
                   vals
                   (filter #(< 1 (count %)))
                   (sort-by #(:id (first %)))
                   vec)
        single (mapv vector patterns)
        fused-ids (into #{} (comp cat (map :id)) fused)
        partition (concat fused (remove #(fused-ids (:id (first %))) single))
        maximum (get request :max-alternatives 32)
        _ (when (> (count partition) maximum)
            (fail! :query-source/limit :planning))
        unit #(unit-plans descriptor identity-attribute indexed? request %)
        required (into []
                       (comp (mapcat unit)
                             (filter #(= :attribute-enumeration (:kind %))))
                       partition)
        required-ids (set (map :id required))]
    (into required
          (comp (mapcat unit)
                (remove #(required-ids (:id %)))
                (take (- maximum (count required))))
          (concat fused single))))

(defn- candidate
  [binding-id bindings kind supplied]
  ;; A row found through a reference denotes that reference exactly.
  {:binding-id binding-id
   :bindings bindings
   :entity (when (= :entity-lookup kind) supplied)})

(defn- tasks
  "The rows a cursor visits: nil for a scan of every row, or segments of
  indexed rows, each with the bindings that may produce facts from them."
  [{:keys [row-of-ref row-of-value]} {:keys [kind requires key-value bindings]}
   inputs rows-of]
  (let [one     (fn [row] (when row (doto (IntArrayList. 1) (.add (int row)))))
        rows-of (case kind
                  :index-lookup rows-of
                  :entity-lookup #(one (row-of-ref %))
                  #(one (row-of-value %)))
        task    (fn [binding-id bindings supplied]
                  (when-let [rows (rows-of supplied)]
                    [rows [(candidate binding-id bindings kind supplied)]]))]
    (cond (= :attribute-enumeration kind) nil
          (seq requires)
          (let [variables (mapv :variable requires)]
            (into []
                  (keep (fn [{:keys [binding-id values]}]
                          (task binding-id
                                (into bindings (map vector variables values))
                                (first values))))
                  inputs))
          :else (into [] (keep identity) [(task nil bindings key-value)]))))

(defn- row-projector
  "Match one row against its candidate bindings, joining the covered clauses
  through their shared entity. A missing value in any clause drops the row."
  [{:keys [readers read-key make-ref]} identity-attribute
   {:keys [clauses columns bindings predicates]} check!]
  (let [tests   (mapv predicate-test predicates)
        passes? (fn [bound]
                  (reduce (fn [_ t] (if (t bound) true (reduced false)))
                          true
                          tests))
        readers (mapv #(when-not (= identity-attribute (:attribute %))
                         (get readers (:attribute %)))
                      clauses)
        key?    (some #(= identity-attribute (:attribute %)) clauses)
        entity? (not= :ignore (ffirst (:terms (first clauses))))
        scan    [(candidate nil bindings nil nil)]
        n       (count clauses)
        each    (fn [bindings vs f]
                  (loop [bound bindings
                         i     0]
                    (if (= i n)
                      bound
                      (when-let [bound (f bound (nth clauses i) (nth vs i))]
                        (recur bound (inc i))))))]
    (fn [row candidates]
      (let [key   (when key? (read-key row))
            vs    (mapv (fn [read]
                          (if read
                            (read row check!)
                            (if (= 1 (count key)) (first key) key)))
                        readers)
            built (volatile! nil)]
        (when (every? some? vs)
          (into
            []
            (keep
              (fn [{:keys [binding-id bindings entity]}]
                ;; Test the values before paying for an entity reference.
                (when (some-> (each bindings
                                    vs
                                    (fn [bound {:keys [terms]} v]
                                      (pattern/match bound
                                        [(nth terms 2)] [v])))
                              passes?)
                  (let [e (when entity?
                            (or entity
                                @built
                                (vreset! built
                                         (make-ref (or key (read-key row))))))]
                    (when-let [matched (each bindings
                                             vs
                                             (fn [bound
                                                  {:keys [terms attribute]} v]
                                               (pattern/match bound
                                                 terms [e attribute v])))]
                      [(mapv matched (map :variable columns)) binding-id])))))
            (or candidates scan)))))))

(defn- next-entry!
  [{:keys [project tasks n state session-state metrics control]}]
  (let [project @project]
    (loop []
      (let [{:keys [queue index offset]} @state
            index  (long index)
            offset (long (or offset 0))]
        (cond (seq queue) (peek queue)
              (= index n) nil
              :else (let [reads   (long (:read-rows @metrics))
                          _       (when (zero? (bit-and reads 255))
                                    (active! session-state control))
                          [^IntArrayList rows candidates] (when tasks
                                                            (nth tasks index))
                          row     (if rows (.get rows (int offset)) index)
                          last?   (or (nil? rows) (= (inc offset) (.size rows)))
                          entries (project row candidates)]
                      (swap! metrics assoc :read-rows (inc reads))
                      (swap! state assoc
                        :index (if last? (inc index) index)
                        :offset (if last? 0 (inc offset))
                        :queue (when (seq entries)
                                 (into clojure.lang.PersistentQueue/EMPTY
                                       entries)))
                      (recur)))))))

(def ^:private empty-vector-bytes (value/value-charge []))

(defn- window-cap
  "Bytes a batch may reserve: a sixteenth of the query's retained-memory
  budget, so in-flight batches leave room for query state, but at least 64 KiB."
  ^long [request]
  (max 65536 (quot (long (get-in request [:limits :retained-bytes] 0)) 16)))

(defn- fetch!
  [{:keys [columns state session-state control metrics n dependent? window-cap]
    :as cursor} max-rows max-bytes]
  (let [check!       #(active! session-state control)
        ;; Sizing and copying visit every value; check per stretch of them.
        observe!     (throttled 4096 check!)
        first-entry  (next-entry! cursor)
        ;; Charge the detached rows. A borrowed subvector may pin its
        ;; parent.
        row-charge   (fn [[row binding-id]]
                       (+' (- (value/copy-charge [row] observe!)
                              empty-vector-bytes)
                           (if dependent?
                             (- (value/value-charge [binding-id])
                                empty-vector-bytes)
                             0)))
        ;; Mirrors batch-charge-bytes; a dependent batch adds its ID
        ;; vector.
        first-charge (cond first-entry
                           (+' 64
                               (value/value-charge columns)
                               empty-vector-bytes
                               (if dependent? (+ 64 empty-vector-bytes) 0)
                               (row-charge first-entry))
                           dependent? (spi/batch-charge-bytes columns [] [])
                           :else 0)
        _            (when (> first-charge max-bytes)
                       (throw (ex-info "Dataset batch exceeds its byte budget"
                                       {:error :query-source/limit
                                        :phase :batch
                                        :category :batch-bytes
                                        :maximum max-bytes
                                        :attempted first-charge})))
        window       (volatile! (max (long first-charge)
                                     (min (long max-bytes)
                                          (long window-cap))))
        ;; Admission may have left less than a full window: shrink to
        ;; the smallest viable batch instead of failing the fetch.
        reservation  (when (pos? first-charge)
                       (try (spi/reserve! control
                                          {:retained-bytes @window
                                           :in-flight-batches 1})
                            (catch clojure.lang.ExceptionInfo e
                              (if (and (= :query-source/limit
                                          (:error (ex-data e)))
                                       (< (long first-charge) @window))
                                (do (vreset! window (long first-charge))
                                    (spi/reserve!
                                     control
                                     {:retained-bytes @window
                                      :in-flight-batches 1}))
                                (throw e)))))]
    (try
      ;; The batch charge is its fixed overhead plus a sum over rows, so
      ;; the running total is the charge of the owned batch, as core
      ;; recomputes.
      (let [[rows ids bytes]
            (if first-entry
              (loop [rows  []
                     ids   []
                     bytes 0]
                (if (= (count rows) max-rows)
                  [rows ids bytes]
                  (if-let [entry (next-entry! cursor)]
                    (let [candidate (if (empty? rows)
                                      first-charge
                                      (+' bytes (row-charge entry)))]
                      (if (> candidate @window)
                        [rows ids bytes]
                        (let [owned (value/owned-copy (first entry) observe!)]
                          (swap! state update :queue pop)
                          (recur (conj rows owned)
                                 (conj ids (second entry))
                                 (long candidate)))))
                    [rows ids bytes])))
              [[] [] first-charge])

            {:keys [index queue]} @state
            exhausted? (and (= n index)
                            (empty? queue))]
        (check!)
        (swap! metrics #(-> %
                            (update :batches inc)
                            (update :rows + (count rows))
                            (update :charged-bytes + bytes)))
        (cond-> {:columns columns
                 :rows rows
                 :row-count (count rows)
                 :byte-count bytes
                 :reservation reservation
                 :exhausted? exhausted?}
          dependent? (assoc :binding-ids ids)))
      (catch Throwable e
        (when reservation (spi/release! reservation))
        (throw e)))))

(defrecord Cursor [control project tasks columns n dependent? window-cap state
                   session-state metrics reservation on-close]
  spi/IQuerySourceCursor
  (-next-batch! [this request]
    (let [{:keys [max-rows max-bytes]} request
          started (System/nanoTime)]
      (ensure! (and (identical? control (:control request))
                    (pos-int? max-rows)
                    (pos-int? max-bytes))
               :fetch)
      (active! state control)
      (try
        (fetch! this max-rows max-bytes)
        (finally
          (swap! metrics update :elapsed-ns + (- (System/nanoTime) started))))))
  (-cursor-metrics [_] @metrics)
  (-close-cursor! [_]
    (let [[before _] (swap-vals! state (constantly {:closed? true}))]
      (when-not (:closed? before)
        (reset! project nil)
        (run! spi/release! reservation)
        (on-close)))
    nil))

(defrecord Session [descriptor identity-attribute pinned request info state
                    reservations]
  spi/IQuerySourceSession
  (-session-info [_] info)
  (-open-cursor [_ open]
    (let [control (:control request)]
      (active! state control)
      (when-not (= (:definition-fingerprint descriptor)
                   (:definition-fingerprint open))
        (fail! :query-source/stale-definition :open))
      (let [plan     (get-in @state [:plans (:plan open)])
            requires (:requires plan)
            inputs   (:bindings open)]
        (ensure! (and plan
                      (= (:id plan) (:alternative-id open))
                      (= (select-keys open route-keys)
                         (select-keys plan route-keys))
                      (= (select-keys open context-keys)
                         (select-keys request context-keys))
                      (nil? (:cursor @state)))
                 :open)
        (if (seq requires)
          (do (ensure!
                (and (vector? inputs)
                     (<= 1 (count inputs) (:max-binding-rows constraints))
                     (every? (fn [{:keys [binding-id values]}]
                               (and (int? binding-id)
                                    (vector? values)
                                    (= (count requires) (count values))))
                             inputs))
                :open)
              (when (> (spi/binding-charge-bytes requires inputs)
                       (min (:max-binding-bytes constraints)
                            (get-in request [:limits :binding-bytes])))
                (fail! :query-source/limit :open)))
          (ensure! (not (contains? open :bindings)) :open))
        (let [data      @pinned
              attribute (when (= :index-lookup (:kind plan))
                          (:attribute (first (filter #(= (:anchor plan)
                                                         (:id %))
                                                     (:clauses plan)))))
              tokens    (atom [])
              built     (atom nil)
              charge!   (fn [bytes]
                          (swap! tokens conj
                                 (spi/reserve! control
                                               {:retained-bytes bytes})))
              admit     (fn [index]
                          (swap! tokens conj
                                 (spi/reserve!
                                  control
                                  {:retained-bytes
                                   (+ 4096
                                      (* 2 (:ref-bytes data))
                                      (if (seq @tokens)
                                        0
                                        (:bytes index 0))
                                      (* 3 (value/value-charge
                                            inputs)))}))
                          ;; Probe: a fetch window must fit alongside
                          ;; admission, or the cursor strands at fetch
                          ;; time. Released at once; fetch re-reserves
                          ;; its (possibly shrunk) window per batch.
                          (when index
                            (let [probe (spi/reserve!
                                          control
                                          {:retained-bytes
                                           (window-cap request)})]
                              (spi/release! probe))))
              forget!   (fn []
                          (when @built
                            ((:forget-index! data) attribute @built)
                            (reset! built nil)))
              release!  (fn []
                          (run! spi/release! @tokens)
                          (reset! tokens []))]
          (try
            (let [outcome (try (let [index (when attribute
                                             ((:index! data)
                                              attribute
                                              #(active! state control)
                                              charge!))]
                                 (when (seq @tokens)
                                   (reset! built index))
                                 (admit index)
                                 (or index ::none))
                               (catch Throwable e
                                 (release!)
                                 (forget!)
                                 (if (and attribute ;; scan fallback is for index plans only
                                                 (empty? requires)
                                          (= :query-source/limit
                                             (:error (ex-data e))))
                                   ::scan
                                   (throw e))))
                  scan?   (= ::scan outcome)
                  index   (when (map? outcome) outcome)]
              (when scan? (admit nil))
              (let [tasks  (tasks data
                                  (if scan?
                                    (assoc plan
                                           :kind :attribute-enumeration)
                                    plan)
                                  inputs (:rows-of index))
                    cursor (->Cursor control
                                     (atom (row-projector
                                            data
                                            identity-attribute
                                            plan
                                            (throttled 4096
                                                       #(active! state
                                                                 control))))
                                     tasks
                                     (:columns plan)
                                     (if tasks (count tasks) (:rows data))
                                     (boolean (seq requires))
                                     (window-cap request)
                                     (atom {:index 0})
                                     state
                                     (atom {:batches 0
                                            :rows 0
                                            :charged-bytes 0
                                            :read-rows 0
                                            :read-bytes nil
                                            :external-requests 0
                                            :elapsed-ns 0})
                                     @tokens
                                     #(swap! state dissoc :cursor))]
                (swap! state assoc :cursor cursor)
                cursor))
            (catch Throwable e
              (release!)
              (forget!)
              (throw e))))))) 
  (-cancel-session! [_ _] (swap! state assoc :cancelled? true) nil)
  (-close-session! [_]
    (let [[before _] (swap-vals! state (constantly {:closed? true}))]
      (when-not (:closed? before)
        (when-let [cursor (:cursor before)] (spi/-close-cursor! cursor))
        (reset! pinned nil)
        (run! spi/release! @reservations)
        (reset! reservations [])))
    nil))

(defrecord DatasetSource [descriptor identity-attribute data]
  spi/IQuerySource
  (-source-info [_] descriptor)
  (-open-session [_ request]
    (let [control (:control request)]
      (spi/check-active! control)
      (ensure! (and (= 2 (:spi-version request))
                    (= #{} (:features request))
                    (#{:snapshot :statement :best-effort}
                     (:consistency request))
                    (seq (:source-descriptors request))
                    (every? #(= descriptor %) (:source-descriptors request)))
               :acquisition)
      (let [reservation (spi/reserve! control
                                      {:retained-bytes (+ (:bytes data)
                                                          (value/value-charge
                                                            descriptor))})]
        (try (->Session descriptor
                        identity-attribute
                        (atom data)
                        request
                        (merge (select-keys descriptor
                                            [:source-instance-id
                                             :compute-context-id])
                               {:spi-version 2
                                :features #{}
                                :consistency :snapshot
                                :session-id (UUID/randomUUID)
                                :data-version (:version data)
                                :authorization-token :tmd-caller
                                :acquired-at-ms (System/currentTimeMillis)
                                :consumption {:opens :many :max-open-cursors 1}
                                :request-constraints request-constraints})
                        (atom {:plans {}})
                        (atom [reservation]))
             (catch Throwable e (spi/release! reservation) (throw e))))))
  (-plan-source [_ {:keys [state reservations] :as session} request]
    (let [control (:control request)]
      (active! state control)
      (ensure!
        (and (= descriptor (:source-descriptor request) (:descriptor session))
             (identical? control (get-in session [:request :control]))
             (= (:query-id request) (get-in session [:request :query-id]))
             (= (:scope-id request) (get-in descriptor [:scope :id])))
        :planning)
      {:alternatives
       (mapv
         (fn [{:keys [id kind anchor requires columns clauses predicates]
               :as plan}]
           (let [handle      (Object.)
                 reservation (spi/reserve!
                               control
                               {:retained-bytes
                                (+ 2048 (* 2 (value/value-charge plan)))})]
             (try (swap! state assoc-in
                    [:plans handle]
                    (value/owned-copy plan #(spi/check-active! control)))
                  (swap! reservations conj reservation)
                  {:id id
                   :plan handle
                   :covers (into #{} (map :id) clauses)
                   :prefilters (into #{} (map :id) predicates)
                   :requires requires
                   :columns columns
                   :scope-id (:scope-id request)
                   :completion :all-bindings
                   :constraints constraints
                   :estimate
                   (estimate plan identity-attribute (:rows @(:pinned session)))

                   :access {:kind (if (= :index-lookup kind) :value-lookup kind)
                            :anchor-clause anchor}
                   :properties
                   {:replay :identical :ordering [] :blocking-state :none}

                   :explain {:label (case kind
                                      :attribute-enumeration
                                      "tech.ml.dataset column scan"
                                      :index-lookup
                                      "tech.ml.dataset value index lookup"
                                      "tech.ml.dataset key lookup")}}
                  (catch Throwable e (spi/release! reservation) (throw e)))))
         (plans descriptor
                identity-attribute
                (:indexed? @(:pinned session))
                request))})))

(defn source
  "Create a reusable source for a caller-owned :dataset and validate its keys.
  Supply a :compute-context-id in the profile. Keep the dataset backing stable
  and open while the source is in use."
  [accepted {:keys [dataset compute-context-id] :as profile}]
  (ensure! (and (map? profile)
                (= #{:dataset :compute-context-id} (set (keys profile)))
                (some? compute-context-id))
           :profile)
  (let [compiled   (tm/compiled! accepted)
        descriptor (mapping/compiled-source-info compiled compute-context-id)
        data       (snapshot/capture! dataset accepted)]
    (->DatasetSource (assoc descriptor ::capture-id (:version data))
                     (get-in accepted [:identity :attribute])
                     data)))
