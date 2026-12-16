(ns ^:no-doc datalevin.federation.sql
  "Read-only table snapshots, scans, and key lookups for SQL adapters."
  (:require
   [clojure.string :as str]
   [datalevin.federation.entity-ref :as ref]
   [datalevin.federation.fingerprint :as fp]
   [datalevin.federation.mapping :as mapping]
   [datalevin.federation.pattern :as pattern]
   [datalevin.federation.sql.jdbc :as jdbc :refer [ensure! fail!]]
   [datalevin.federation.sql.mapping :as sm]
   [datalevin.federation.sql.relational :as rel]
   [datalevin.query.source :as spi]
   [datalevin.query.source.value :as value])
  (:import
   [java.lang AutoCloseable]
   [java.nio.charset StandardCharsets]
   [java.sql ResultSet]
   [java.util UUID]
   [datalevin.utl QueryKey$KeyMap]))

(set! *warn-on-reflection* true)

(defn discover
  "Read column metadata and the primary key from [schema table] in a local
  file."
  [engine profile table]
  (jdbc/table! table)
  (let [profile    (jdbc/profile! engine profile)
        connection (jdbc/connect! engine profile)]
    (try
      ((:catalog! engine) {:connection connection :active (atom nil)} table nil)
      (finally (jdbc/disconnect! engine profile connection)))))

(def ^:private constraints
  {:max-binding-rows 256
   :max-binding-bytes 262144
   :max-request-binding-rows 256})
(def ^:private requests {:max-concurrent-requests 1 :rate-limit nil})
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

;; Without column statistics, the textbook defaults: an equality keeps a
;; twentieth of the rows, a range a third, a LIKE a quarter. Correlated
;; filters are not multiplied; the most selective one bounds the estimate.
(def ^:private selectivity
  {:= 0.05 :in 0.05 :< 0.33 :<= 0.33 :> 0.33 :>= 0.33 :like 0.25})

(defn- estimate
  "Rows an access returns, from the table's row count captured when the
  session was acquired. A key lookup returns at most one row per key. These
  numbers only rank plans; they never establish emptiness."
  [{:keys [kind requires infos prefilters]} {:keys [rows observed-at-ms]}]
  (let [dependent? (boolean (seq requires))]
    (if-not (and (number? rows)
                 (not (neg? rows))
                 observed-at-ms)
      (unknown-estimate dependent?)
      (let [rows     (double rows)
            filtered (reduce min
                             1.0
                             (concat
                               (keep #(when (:value-filter %) (:= selectivity))
                                     infos)
                               (keep #(selectivity (:operator %)) prefilters)))
            n        (if (= :attribute-enumeration kind)
                       (* rows filtered)
                       (min rows 1.0))]
        (assoc (unknown-estimate dependent?)
               (if dependent? :rows-per-binding :rows)
               n
               :confidence :low
               :provenance {:kind :statistics
                            :id "sql-table-rows-v1"
                            :observed-at-ms observed-at-ms
                            :valid-for-ms nil})))))

(defn- descriptor
  [engine compiled profile]
  (assoc (mapping/compiled-source-info compiled (:compute-context-id profile))
         ::accepted (:accepted compiled)
         ;; Engine profile keys tune connection reuse, not what a query
         ;; reads.
         ::profile
         (fp/accepted-fingerprint
           :definition
           [(:provider engine)
            (apply dissoc profile (keys (:profile-defaults engine)))])))

(defn- pattern-columns
  [descriptor clause]
  (let [attribute (second (nth (:terms clause) 1))
        types     (get-in descriptor [:pattern-contract :attributes attribute])]
    (when-not types (fail! :query-source/unsupported :planning))
    (mapv #(hash-map :type % :nullable? false)
          [(:entity-type types) :keyword (:value-type types)])))

(defn- known
  [request [tag x]]
  (cond (= :const tag) [x]
        (and (= :var tag)
             (contains? (:bindings request) x))
        [(get (:bindings request) x)]))

(defn- lookup
  [request term column kind]
  (let [[tag x] term
        value   (known request term)
        input   (assoc column :variable x)]
    (cond (and value
               (value/matches-type? (:type column) (first value)))
          {:kind kind :key-value (first value) :requires []}
          (and (= :var tag)
               (not value)
               (some #{input} (:available-inputs request)))
          {:kind kind :requires [input]})))

(defn- value-filter
  "A known value of a non-identity attribute, as [value], when SQL equality on
  its type selects every row that Datalevin equality would. Collations may
  select more; pattern/match still decides each fact."
  [engine request term column]
  (when-let [[x :as value] (known request term)]
    (when (and (contains? (:filter-types engine) (:type column))
               (value/matches-type? (:type column) x))
      value)))

(defn- clause-info
  "One covered pattern: its clause, attribute, typed terms, physical column
  (nil for the identity attribute), and any pushed value equality."
  [engine descriptor request clause]
  (let [terms     (:terms clause)
        attribute (second (nth terms 1))
        columns   (pattern-columns descriptor clause)
        accepted  (::accepted descriptor)
        identity? (= attribute (get-in accepted [:identity :attribute]))]
    (cond-> {:clause clause
             :attribute attribute
             :types columns
             :column (get-in accepted
                             [:attributes attribute :extraction :expression 1])}
      (not identity?) (merge (when-let [v (value-filter engine
                                                        request
                                                        (nth terms 2)
                                                        (nth columns 2))]
                               {:value-filter v})))))

(def ^:private comparisons {:< "<" :<= "<=" :> ">" :>= ">=" := "="})
(def ^:private reversed {:< :> :<= :>= :> :< :>= :<= := := :in :in})

(defn- fits-utf8?
  "Each UTF-16 code unit takes at most three UTF-8 bytes. Only encode
  patterns close enough to the limit that their contents matter."
  [^String pattern ^long limit]
  (let [n (.length pattern)]
    (or (<= (* 3 n) limit)
        (and (<= n limit)
             (<= (alength (.getBytes pattern StandardCharsets/UTF_8)) limit)))))

(defn- prefilter
  "A SQL condition selecting at least the rows whose column value satisfies
  `value operator x`, as [sql params], or nil when none is established.
  Core keeps the predicate as a residual, so SQL may select more."
  [engine requirements column type operator x]
  (let [c         (jdbc/identifier column)
        equality? #(and (contains? (:filter-types engine) type)
                        (value/matches-type? type %))]
    (case operator
      (:< :<= :> :>=)
      (let [op (comparisons operator)]
        (cond (and (= :long type)
                   (int? x))
              [(str c " " op " ?") [(long x)]]
              ;; Core compares by `compare`, under which NaN equals every
              ;; number: It satisfies <= and >=. SQL sorts NaN last, so >=
              ;; keeps it and <= must add it back. An engine without :nan
              ;; cannot store NaN.
              (and (= :double type)
                   (instance? Double x)
                   (not (Double/isNaN x)))
              (if-let [nan (and (= :<= operator)
                                (:nan engine))]
                [(str "(" c " <= ? OR " (nan c) ")") [x]]
                [(str c " " op " ?") [x]])
              ;; Binary order of an ASCII cutoff agrees with Java string
              ;; order: The first character that differs from the cutoff
              ;; decides both, and any non-ASCII character sorts after
              ;; every ASCII one.
              (and (= :string type)
                   (string? x)
                   (every? #(< 0 (int %) 128) x))
              (when-let [ordered ((:binary-order engine) c requirements)]
                [(str ordered " " op " ?") [x]])))
      := (when (equality? x) [(str c " = ?") [x]])
      :in (when (and (or (sequential? x) (set? x))
                     (<= 1 (count x) 256)
                     (every? equality? x))
            (let [xs (vec (distinct x))]
              [(str c " IN (" (str/join ", " (repeat (count xs) "?")) ")") xs]))
      ;; SQLite LIKE also ignores ASCII case, which only selects more
      ;; rows. Its matcher stops at an embedded NUL, though, where core's
      ;; matcher continues: rows holding a NUL pass through to the
      ;; residual instead of being discarded here.
      :like (when (= :string type)
              (when-let [p (rel/like-pattern x)]
                (if (= :sqlite (:provider engine))
                  (when (fits-utf8? p (:max-like-pattern-bytes engine))
                    [(str "(" c " LIKE ? ESCAPE '!'"
                          " OR instr(" c ", char(0)) > 0)")
                     [p]])
                  [(str c " LIKE ? ESCAPE '!'") [p]])))
      nil)))

(defn- prefilters
  "Predicates on values these clauses project, pushed as SQL superset filters."
  [engine descriptor request infos]
  (let [{:keys [requirements]} (::accepted descriptor)
        primary-key (:primary-key requirements)
        targets     (reduce (fn [m {:keys [clause column types]}]
                              (let [[tag v] (nth (:terms clause) 2)
                                    column  (or column
                                                (when (= 1 (count primary-key))
                                                  (first primary-key)))]
                                (if (and (= :var tag)
                                         column
                                         (not (contains? m v))
                                         (not (contains? (:bindings request)
                                                         v)))
                                  (assoc m v [column (:type (nth types 2))])
                                  m)))
                            {}
                            infos)]
    (into
      []
      (keep
        (fn [{:keys [id kind operator args semantics-version]}]
          (when (and (= :predicate kind)
                     (= 1 semantics-version)
                     (= 2 (count args)))
            (let [[a b] args
                  [[tag v] [ctag x] op] (if (and (= :const (first a))
                                                 (= :var (first b)))
                                          [b a (reversed operator)]
                                          [a b operator])]
              (when (and op
                         (= :var tag)
                         (= :const ctag))
                (when-let [[column type] (targets v)]
                  (when-let [[sql params]
                             (prefilter engine requirements column type op x)]
                    {:id id :operator op :sql sql :params params})))))))
      (:clauses request))))

(defn- unit-columns
  "Output columns of the covered clauses, each variable once."
  [infos]
  (reduce (fn [result {:keys [clause types]}]
            (reduce (fn [result [[tag variable] column]]
                      (if (and (= :var tag)
                               (not-any? #(= variable (:variable %)) result))
                        (conj result (assoc column :variable variable))
                        result))
                    result
                    (map vector (:terms clause) types)))
          []
          infos))

(defn- units
  "Accessible clause sets: every pattern alone and, when several patterns share
  an entity variable or constant, those patterns fused into one row access.
  A table key is unique and non-null and every attribute is one column, so a
  row carries exactly one value of each attribute and fusing is the join."
  [patterns]
  (let [groups (->> patterns
                    (remove #(= :ignore (ffirst (:terms %))))
                    (group-by #(first (:terms %)))
                    vals
                    (filter #(< 1 (count %)))
                    (sort-by #(:id (first %))))]
    {:fused (vec groups) :single (mapv vector patterns)}))

(defn- unit-plans
  "Alternatives over one clause set: a scan, an entity lookup, and a value
  lookup on each identity pattern. The first clause anchors the scan."
  [engine descriptor request clauses]
  (let [infos  (mapv #(clause-info engine descriptor request %) clauses)
        anchor (first clauses)
        terms  (:terms anchor)
        base   (merge (select-keys request (conj route-keys :bindings))
                      {:infos infos
                       :columns (unit-columns infos)
                       :prefilters (prefilters engine descriptor request infos)
                       :definition-fingerprint (:definition-fingerprint
                                                 descriptor)})
        suffix (str/join "-" (map :id clauses))]
    (into []
          (comp (filter first)
                (map (fn [[path anchor]]
                       (merge base
                              path
                              {:anchor anchor
                               :id (keyword (name (:kind path))
                                            (str suffix
                                                 (when (= :value-lookup
                                                          (:kind path))
                                                   (str "-"
                                                        (:id anchor)))))}))))
          (concat [[{:kind :attribute-enumeration :requires []} anchor]
                   [(lookup request
                            (first terms)
                            (first (pattern-columns descriptor anchor))
                            :entity-lookup) anchor]]
                  (for [{:keys [clause column types]} infos
                        :when (nil? column)]
                    [(lookup request
                             (nth (:terms clause) 2)
                             (nth types 2)
                             :value-lookup) clause])))))

(defn- plans
  "Fused alternatives first, then single-pattern ones, within the response
  cap. A scan of every unit that partitions the patterns stays, so a schedule
  always exists."
  [engine descriptor request]
  (let [patterns     (filterv #(= :pattern (:kind %)) (:clauses request))
        {:keys [fused single]} (units patterns)
        fused-ids    (into #{} (comp cat (map :id)) fused)
        partition    (concat fused (remove #(fused-ids (:id (first %))) single))
        maximum      (get request :max-alternatives 32)
        _            (when (> (count partition) maximum)
                       (fail! :query-source/limit :planning))
        all          (mapcat #(unit-plans engine descriptor request %)
                       (concat fused single))
        required     (into []
                           (comp (mapcat
                                   #(unit-plans engine descriptor request %))
                                 (filter #(= :attribute-enumeration (:kind %))))
                           partition)
        required-ids (set (map :id required))]
    (into required
          (comp (remove #(required-ids (:id %)))
                (take (- maximum (count required))))
          all)))

(defn- key-condition
  "Rows whose key is one of n supplied tuples. For a composite key, an engine
  with :key-set-join? matches a batch through a semi-join against the tuples,
  which a columnar engine hashes once instead of testing an OR chain per row
  (DuckDB: 5x faster for 256 keys). A semi-join, like IN, returns each row
  once."
  [engine primary-key n]
  (let [one (str/join " AND "
                      (map #(str (jdbc/identifier %) " = ?") primary-key))]
    (cond (= 1 n) one
          (= 1 (count primary-key)) (str (jdbc/identifier (first primary-key))
                                         " IN ("
                                         (str/join ", " (repeat n "?"))
                                         ")")
          (:key-set-join? engine)
          (let [width (count primary-key)
                names (map #(str "k" %) (range width))]
            (str "("
                 (str/join ", " (map jdbc/identifier primary-key))
                 ") IN (SELECT * FROM (VALUES "
                 (str/join
                   ", "
                   (repeat n (str "(" (str/join ", " (repeat width "?")) ")")))
                 ") AS keys("
                 (str/join ", " names)
                 "))"))
          :else (str "(" (str/join " OR " (repeat n (str "(" one ")"))) ")"))))

(defn- fields
  "Selected columns, their logical types, whether keys are selected, and the
  slot each covered clause reads its value from (:key for the identity)."
  [engine {:keys [accepted]} {:keys [infos]}]
  (let [{:keys [primary-key columns]} (:requirements accepted)
        ;; A scan of `[_ attr ?v]` needs neither key columns nor entity
        ;; refs.
        key?   (some (fn [{:keys [clause column]}]
                       (or (nil? column)
                           (not= :ignore (ffirst (:terms clause)))))
                     infos)
        attrs  (into [] (comp (keep :column) (distinct)) infos)
        names  (into (if key? primary-key []) attrs)
        offset (count names)
        slot   (zipmap attrs (range (- offset (count attrs)) offset))]
    {:names names
     :key? (boolean key?)
     :slots (mapv #(if-let [c (:column %)]
                     (slot c)
                     :key)
                  infos)
     :types (mapv #((:logical-type engine) (get-in columns [% :sql-type]))
                  names)}))

(defn- query-spec
  [engine {:keys [accepted] :as view} {:keys [infos prefilters] :as plan} keys
   maximum]
  (let [{:keys [table primary-key]} (:requirements accepted)
        {:keys [names types key? slots]} (fields engine view plan)
        conditions (concat (when (seq keys)
                             [[(key-condition engine primary-key (count keys))
                               (into [] cat keys)]])
                           (distinct (for [{:keys [column value-filter]} infos
                                           :when column]
                                       (if value-filter
                                         [(str (jdbc/identifier column) " = ?")
                                          value-filter]
                                         [(str (jdbc/identifier column)
                                               " IS NOT NULL") []])))
                           (map (juxt :sql :params) prefilters))
        sql (str "SELECT "
                 (str/join
                   ", "
                   (map #((:projection engine) %1 %2 maximum) names types))
                 " FROM "
                 (jdbc/relation table)
                 (when (seq conditions)
                   (str " WHERE " (str/join " AND " (map first conditions)))))]
    {:sql sql
     :parameters (into [] (mapcat second) conditions)
     :types types
     :key-count (if key? (count primary-key) 0)
     :slots slots
     :catalog (select-keys (:requirements accepted) (:catalog-keys engine))}))

(defn- lookup-key
  "The primary-key tuple a lookup value denotes."
  [kind key-count supplied]
  (case kind
    :entity-lookup (ref/key-tuple supplied)
    :value-lookup (if (= 1 key-count) [supplied] supplied)))

(defn- routes
  "Candidate bindings for fetched rows. Lookups index candidates by their exact
  key tuple, so a row returned through a collation or an IN list only reaches
  the bindings that denote its key. pattern/match still decides each fact."
  [{:keys [kind requires key-value] :as plan} key-count inputs]
  (let [candidate (fn [binding-id bindings supplied]
                    {:binding-id binding-id
                     :bindings bindings
                     ;; An entity lookup returns the supplied reference
                     ;; itself.
                     :entity (when (= :entity-lookup kind) supplied)})]
    (cond
      (seq requires)
      (let [variables (mapv :variable requires)
            index     (QueryKey$KeyMap. (count inputs))
            keys      (mapv
                        (fn [{:keys [binding-id values]}]
                          (let [supplied (first values)
                                key      (lookup-key kind key-count supplied)
                                bindings (into (:bindings plan)
                                               (map vector variables values))]
                            (.put index
                                  key
                                  (conj
                                    (or (.get index key) [])
                                    (candidate binding-id bindings supplied)))
                            key))
                        inputs)]
        {:keys keys :index index})
      (= :attribute-enumeration kind) {:scan
                                       [(candidate nil (:bindings plan) nil)]}
      :else (let [key   (lookup-key kind key-count key-value)
                  index (doto (QueryKey$KeyMap. 1)
                          (.put key
                                [(candidate nil (:bindings plan) key-value)]))]
              {:keys [key] :index index}))))

(defn- active!
  [context state]
  (jdbc/check! context)
  (when (:closed? @state) (fail! :query-source/invalid :execution)))

(defn- row-entries
  "Match one fetched row against its candidate bindings: [[row binding-id] ...].
  Covered clauses join through their shared entity, one after another."
  [{:keys [plan spec routes make-ref]} values]
  (let [{:keys [key-count slots]} spec
        {:keys [infos columns]} plan
        key        (when (pos? (long key-count)) (subvec values 0 key-count))
        vs         (mapv #(if (= :key %)
                            (if (= 1 key-count) (first key) key)
                            (nth values %))
                         slots)
        candidates (if-let [^QueryKey$KeyMap index (:index routes)]
                     (.get index key)
                     (:scan routes))
        entity?    (not= :ignore (ffirst (:terms (:clause (first infos)))))
        built      (volatile! nil)
        each       (fn [bindings f]
                     (reduce (fn [bound i]
                               (or (f bound (nth infos i) (nth vs i))
                                   (reduced nil)))
                             bindings
                             (range (count infos))))]
    (into
      []
      (keep
        (fn [{:keys [binding-id bindings entity]}]
          ;; Test the values before paying for an entity reference.
          (when (each bindings
                      (fn [bound info v]
                        (pattern/match bound
                          [(nth (:terms (:clause info)) 2)] [v])))
            (let [e (when entity?
                      (or entity @built (vreset! built (make-ref key))))]
              (when-let [matched (each bindings
                                       (fn [bound {:keys [clause attribute]} v]
                                         (pattern/match bound
                                           (:terms clause) [e attribute v])))]
                [(mapv #(get matched (:variable %)) columns) binding-id])))))
      candidates)))

(defn- next-entry!
  [{:keys [context opened state spec metrics] :as cursor}]
  (let [{:keys [types catalog]} spec
        scalar (get-in context [:engine :scalar])
        n (count types)
        ^ResultSet result (:result opened)]
    (loop []
      (let [{:keys [queue exhausted?]} @state]
        (cond (seq queue) (peek queue)
              exhausted? nil
              ;; Check cancellation per stretch of rows; fetch! checks per
              ;; batch.
              (do (when (zero? (bit-and (long (:read-rows @metrics)) 255))
                    (active! context state))
                  (.next result))
              (let [values  (loop [i      0
                                   values (transient [])]
                              (if (= i n)
                                (persistent! values)
                                (recur (inc i)
                                       (conj! values
                                              (scalar result
                                                      (inc i)
                                                      (nth types i)
                                                      catalog)))))
                    entries (row-entries cursor values)]
                (swap! metrics update :read-rows inc)
                (when (seq entries)
                  (swap! state assoc
                    :queue
                    (into clojure.lang.PersistentQueue/EMPTY entries)))
                (recur))
              :else (do (swap! state assoc :exhausted? true) nil))))))

(def ^:private empty-vector-bytes (value/value-charge []))

(defn- window-cap
  "Bytes a batch may reserve: a sixteenth of the query's retained-memory
  budget, so in-flight batches leave room for query state, but at least 64 KiB."
  ^long [request]
  (max 65536 (quot (long (get-in request [:limits :retained-bytes] 0)) 16)))

(defn- fetch!
  [{:keys [context plan state metrics dependent? window] :as cursor} max-rows
   max-bytes]
  (active! context state)
  (let [columns     (:columns plan)
        first-entry (next-entry! cursor)
        charge      (fn [rows ids]
                      (if dependent?
                        (spi/batch-charge-bytes columns rows ids)
                        (spi/batch-charge-bytes columns rows)))
        first-bytes (long (if first-entry
                            (charge [(first first-entry)]
                                    [(second first-entry)])
                            (charge [] [])))
        window      (if first-entry
                      (max first-bytes (min (long max-bytes) (long window)))
                      first-bytes)
        _           (when (> first-bytes (long max-bytes))
                      (throw (ex-info "SQL batch exceeds its byte budget"
                                      {:error :query-source/limit
                                       :phase :batch
                                       :category :batch-bytes
                                       :maximum max-bytes
                                       :attempted first-bytes})))
        reservation (when (pos? first-bytes)
                      (spi/reserve! (:control context)
                                    {:retained-bytes window
                                     :in-flight-batches 1}))]
    (try
      (let [[rows ids bytes]
            (if first-entry
              (loop [rows  []
                     ids   []
                     bytes 0]
                (if (= (count rows) max-rows)
                  [rows ids bytes]
                  (if-let [[row binding-id] (next-entry! cursor)]
                    (let [candidate (if (empty? rows)
                                      first-bytes
                                      (+ bytes
                                         (- (value/value-charge [row])
                                            empty-vector-bytes)
                                         (if dependent?
                                           (- (value/value-charge [binding-id])
                                              empty-vector-bytes)
                                           0)))]
                      (if (> candidate window)
                        [rows ids bytes]
                        (do (swap! state update :queue pop)
                            (recur (conj rows row)
                                   (conj ids binding-id)
                                   (long candidate)))))
                    [rows ids bytes])))
              [[] [] first-bytes])

            {:keys [exhausted? queue]} @state]
        (active! context state)
        (swap! metrics #(-> %
                            (update :batches inc)
                            (update :rows + (count rows))
                            (update :charged-bytes + bytes)))
        (cond-> {:columns columns
                 :rows rows
                 :row-count (count rows)
                 :byte-count bytes
                 :reservation reservation
                 :exhausted? (boolean (and exhausted?
                                           (empty? queue)))}
          dependent? (assoc :binding-ids ids)))
      (catch Throwable e
        (when reservation (spi/release! reservation))
        (throw e)))))

(defrecord Cursor [context opened plan spec routes dependent? window state
                   metrics make-ref reservation on-close]
  spi/IQuerySourceCursor
  (-next-batch! [this {:keys [control max-rows max-bytes]}]
    (ensure! (and (identical? (:control context) control)
                  (pos-int? max-rows)
                  (pos-int? max-bytes))
             :fetch)
    (let [started (System/nanoTime)]
      (try
        (jdbc/call! context :fetch #(fetch! this max-rows max-bytes))
        (finally
          (swap! metrics update :elapsed-ns + (- (System/nanoTime) started))))))
  (-cursor-metrics [_] @metrics)
  (-close-cursor! [_]
    (let [[before _] (swap-vals! state (constantly {:closed? true}))]
      (when-not (:closed? before)
        (jdbc/close-result! (:active context) opened)
        (spi/release! reservation)
        (on-close)))
    nil))

(defn- relational-row!
  "The next decoded row, kept pending until a batch takes it."
  [{:keys [context opened read-row state metrics]}]
  (or (:pending @state)
      (when-not (:exhausted? @state)
        (when (zero? (bit-and (long (:read-rows @metrics)) 255))
          (active! context state))
        (let [^ResultSet result (:result opened)]
          (if (.next result)
            (let [row (read-row result)]
              (swap! metrics update :read-rows inc)
              (swap! state assoc :pending row)
              row)
            (do (swap! state assoc :exhausted? true) nil))))))

(defn- relational-fetch!
  [{:keys [context columns state metrics window] :as cursor} max-rows max-bytes]
  (active! context state)
  (let [first-row   (relational-row! cursor)
        first-bytes (long (spi/batch-charge-bytes
                            columns
                            (if first-row [first-row] [])))
        _           (when (> first-bytes (long max-bytes))
                      (throw (ex-info "SQL batch exceeds its byte budget"
                                      {:error :query-source/limit
                                       :phase :batch
                                       :category :batch-bytes
                                       :maximum max-bytes
                                       :attempted first-bytes})))
        window      (if first-row
                      (max first-bytes (min (long max-bytes) (long window)))
                      first-bytes)
        reservation (when (pos? first-bytes)
                      (spi/reserve! (:control context)
                                    {:retained-bytes window
                                     :in-flight-batches 1}))]
    (try
      ;; A batch charges its fixed overhead, even when empty, plus its
      ;; rows.
      (let [[rows bytes]
            (loop [rows  []
                   bytes first-bytes]
              (if (= (count rows) max-rows)
                [rows bytes]
                (if-let [row (relational-row! cursor)]
                  (let [candidate (if (empty? rows)
                                    first-bytes
                                    (+ bytes
                                       (- (value/value-charge [row])
                                          empty-vector-bytes)))]
                    (if (> candidate window)
                      [rows bytes]
                      (do (swap! state dissoc :pending)
                          (recur (conj rows row) (long candidate)))))
                  [rows bytes])))

            {:keys [exhausted? pending]} @state]
        (active! context state)
        (swap! metrics #(-> %
                            (update :batches inc)
                            (update :rows + (count rows))
                            (update :charged-bytes + bytes)))
        {:columns columns
         :rows rows
         :row-count (count rows)
         :byte-count bytes
         :reservation reservation
         :exhausted? (boolean (and exhausted?
                                   (nil? pending)))})
      (catch Throwable e
        (when reservation (spi/release! reservation))
        (throw e)))))

(defrecord RelationalCursor [context opened columns read-row window state
                             metrics reservation on-close]
  spi/IQuerySourceCursor
  (-next-batch! [this {:keys [control max-rows max-bytes]}]
    (ensure! (and (identical? (:control context) control)
                  (pos-int? max-rows)
                  (pos-int? max-bytes))
             :fetch)
    (let [started (System/nanoTime)]
      (try
        (jdbc/call! context :fetch #(relational-fetch! this max-rows max-bytes))
        (finally
          (swap! metrics update :elapsed-ns + (- (System/nanoTime) started))))))
  (-cursor-metrics [_] @metrics)
  (-close-cursor! [_]
    (let [[before _] (swap-vals! state (constantly {:closed? true}))]
      (when-not (:closed? before)
        (jdbc/close-result! (:active context) opened)
        (spi/release! reservation)
        (on-close)))
    nil))

(defn- open-relational!
  [{:keys [context state views request]} open]
  (active! context state)
  (let [{:keys [plan columns]} open
        control (:control context)
        engine  (:engine context)
        maximum (long (get-in context [:profile :max-row-bytes]))]
    ;; The plan names its tables by definition; this session's views hold
    ;; the same definitions under the acquired snapshot.
    (ensure! (and (= "relational" (:alternative-id open))
                  (map? plan)
                  (vector? columns)
                  (string? (:sql plan))
                  (vector? (:params plan))
                  (vector? (:layout plan))
                  (= (count columns) (count (:layout plan)))
                  (seq (:fingerprints plan))
                  (every? #(contains? views %) (:fingerprints plan))
                  (= (select-keys open context-keys)
                     (select-keys request context-keys))
                  (not (contains? open :bindings))
                  (nil? (:cursor @state)))
             :open)
    (let [strings (count (filter #{:string} (mapcat :types (:layout plan))))
          token   (spi/reserve! control
                                {:retained-bytes
                                 (+ 4096
                                    (* 4 maximum strings)
                                    (* 64 (count columns))
                                    (* 3 (value/value-charge plan)))})]
      (try
        (let [metrics  (atom {:batches 0
                              :rows 0
                              :charged-bytes 0
                              :read-rows 0
                              :read-bytes nil
                              :external-requests 1
                              :elapsed-ns 0})
              read-row (rel/row-reader engine plan)
              opened   (jdbc/execute! context :open (:sql plan) (:params plan))]
          (try (let [cursor (->RelationalCursor context
                                                opened
                                                columns
                                                read-row
                                                (window-cap request)
                                                (atom {})
                                                metrics
                                                token
                                                #(swap! state dissoc :cursor))]
                 (swap! state assoc :cursor cursor)
                 cursor)
               (catch Throwable e
                 (jdbc/close-result! (:active context) opened)
                 (throw e))))
        (catch Throwable e (spi/release! token) (throw e))))))

(defn- open-cursor!
  [{:keys [context state views request]} open]
  (active! context state)
  (let [control  (:control context)
        plan     (get-in @state [:plans (:plan open)])
        fp       (:definition-fingerprint open)
        view     (get views fp)
        requires (:requires plan)
        inputs   (:bindings open)]
    (when-not view (fail! :query-source/stale-definition :open))
    (ensure! (and plan
                  (= fp (:definition-fingerprint plan))
                  (= (:alternative-id open) (:id plan))
                  (= (select-keys open route-keys)
                     (select-keys plan route-keys))
                  (= (select-keys open context-keys)
                     (select-keys request context-keys))
                  (nil? (:cursor @state)))
             :open)
    (if (seq requires)
      (do (ensure! (and (vector? inputs)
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
    (let [maximum    (long (get-in context [:profile :max-row-bytes]))
          key-count  (count (get-in view
                                    [:accepted :requirements :primary-key]))
          ;; Only TEXT/BLOB-like values can approach max-row-bytes. One
          ;; read holds the transferred bytes and the decoded value.
          read-bytes (reduce +
                             (map #(if (#{:string :bytes} %) (* 4 maximum) 64)
                                  (:types
                                    (fields (:engine context) view plan))))
          token      (spi/reserve! control
                                   {:retained-bytes (+ 4096
                                                       read-bytes
                                                       (* 256 (count inputs))
                                                       (* 3
                                                          (value/value-charge
                                                            [plan inputs])))})]
      (try (let [routes (routes plan key-count inputs)
                 spec
                 (query-spec (:engine context) view plan (:keys routes) maximum)

                 metrics (atom {:batches 0
                                :rows 0
                                :charged-bytes 0
                                :read-rows 0
                                :read-bytes nil
                                :external-requests 1
                                :elapsed-ns 0})
                 opened
                 (jdbc/execute! context :open (:sql spec) (:parameters spec))]
             (try (let [cursor (->Cursor context
                                         opened
                                         plan
                                         spec
                                         routes
                                         (boolean (seq requires))
                                         (window-cap request)
                                         (atom {})
                                         metrics
                                         (:make-ref view)
                                         token
                                         #(swap! state dissoc :cursor))]
                    (swap! state assoc :cursor cursor)
                    cursor)
                  (catch Throwable e
                    (jdbc/close-result! (:active context) opened)
                    (throw e))))
           (catch Throwable e (spi/release! token) (throw e))))))

(defrecord Session [views request context info state reservations registration]
  spi/IQuerySourceSession
  (-session-info [_] info)
  (-open-cursor [this open] (open-cursor! this open))

  spi/IRelationalQuerySession
  (-open-relational-cursor [this open] (open-relational! this open))
  (-cancel-session! [_ _] (jdbc/interrupt! (:active context)) nil)
  (-close-session! [_]
    (let [[before _] (swap-vals! state (constantly {:closed? true}))]
      (when-not (:closed? before)
        (when-let [cursor (:cursor before)] (spi/-close-cursor! cursor))
        (spi/unregister-cancel! registration)
        (jdbc/disconnect! (:engine context)
                          (:profile context)
                          (:connection context))
        (jdbc/close! (:limiter context))
        (run! spi/release! @reservations)))
    nil))

(defn- prepare-views!
  [engine owner profile descriptors]
  (into {}
        (map (fn [d]
               (let [accepted (::accepted d)
                     compiled (sm/compiled! engine accepted)]
                 (ensure! (and (= (:source-instance-id d)
                                  (:source-instance-id owner))
                               (= d (descriptor engine compiled profile)))
                          :acquisition)
                 [(:definition-fingerprint d)
                  {:accepted accepted
                   :descriptor d
                   :make-ref (ref/reference-constructor
                               (get-in accepted [:identity :type])
                               ref/codec-limits)}])))
        descriptors))

(defn- statistics!
  "Capture each table's row count for planning, which performs no I/O. An
  engine without a cheap count leaves estimates unknown."
  [engine context views]
  (if-let [row-count! (:row-count! engine)]
    (let [observed (System/currentTimeMillis)]
      (update-vals
        views
        (fn [{:keys [accepted] :as view}]
          (if-some [rows (row-count! context (:requirements accepted))]
            (assoc view :statistics {:rows rows :observed-at-ms observed})
            view))))
    views))

(defn- acquire!
  [engine owner profile request]
  (let [control     (:control request)
        descriptors (:source-descriptors request)
        _           (ensure! (and (= 2 (:spi-version request))
                                  (= #{} (:features request))
                                  (#{:snapshot :statement :best-effort}
                                   (:consistency request))
                                  (some #{owner} descriptors))
                             :acquisition)
        token       (spi/reserve! control
                                  {:retained-bytes
                                   (+ 32768
                                      (* 4 (value/value-charge descriptors)))})
        opened      (atom {})
        active      (atom nil)]
    (try
      (let [views        (prepare-views! engine owner profile descriptors)
            limiter      (spi/request-limiter control requests)
            _            (swap! opened assoc :limiter limiter)
            connection   (with-open [^AutoCloseable _ (spi/acquire-request!
                                                        limiter)]
                           (jdbc/connect! engine profile))
            _            (swap! opened assoc :connection connection)
            engine       (if-let [limit (:like-pattern-limit engine)]
                           (assoc engine :max-like-pattern-bytes
                                  (jdbc/call! nil :acquisition
                                              #(limit connection)))
                           engine)
            registration (spi/register-cancel! control
                                               (fn [_]
                                                 (jdbc/interrupt! active)))
            _            (swap! opened assoc :registration registration)
            context      {:control control
                          :active active
                          :limiter limiter
                          :connection connection
                          :profile profile
                          :engine engine}
            id           (UUID/randomUUID)]
        (doseq [{:keys [accepted]} (vals views)]
          (let [{:keys [table columns] :as requirements} (:requirements
                                                           accepted)]
            (when-not (= requirements
                         ((:catalog! engine) context table (keys columns)))
              (fail! :query-source/stale-definition :acquisition))
            (when-let [verify! (:verify! engine)]
              (verify! context requirements))))
        (jdbc/check! context)
        (->Session
          (if (false? (:datalevin.query.source/estimates? request))
            views
            (statistics! engine context views))
          request
          context
          (merge (select-keys owner [:source-instance-id :compute-context-id])
                 {:spi-version 2
                  :features #{}
                  :consistency :snapshot
                  :session-id id
                  :data-version id
                  :authorization-token (:provider engine)
                  :acquired-at-ms (System/currentTimeMillis)
                  :consumption {:opens :many :max-open-cursors 1}
                  :request-constraints requests})
          (atom {:plans {}})
          (atom [token])
          registration))
      (catch Throwable e
        (let [{:keys [limiter connection registration]} @opened]
          (when registration (spi/unregister-cancel! registration))
          (jdbc/disconnect! engine profile connection)
          (jdbc/close! limiter)
          (spi/release! token))
        (throw e)))))

(defrecord SQLSource [engine descriptor profile]
  spi/IRelationalQuerySource
  (-plan-relational [_ request]
    ;; Pure: the plan is compiled from the accepted mappings alone.
    (when-let [plan (rel/compile-query engine
                                       descriptor
                                       request
                                       (:max-row-bytes profile))]
      {:plan plan :columns (:columns request)}))

  spi/IQuerySource
  (-source-info [_] descriptor)
  (-open-session [_ request] (acquire! engine descriptor profile request))
  (-plan-source [_ session request]
    (let [{:keys [context state views reservations]} session
          control (:control context)]
      (active! context state)
      (ensure! (and (= descriptor
                       (:source-descriptor request)
                       (get-in views
                               [(:definition-fingerprint descriptor)
                                :descriptor]))
                    (identical? control (:control request))
                    (= (:query-id (:request session)) (:query-id request))
                    (= (:scope-id request) (get-in descriptor [:scope :id])))
               :planning)
      {:alternatives
       (mapv
         (fn [{:keys [id anchor infos prefilters requires columns kind]
               :as plan}]
           (let [handle (Object.)
                 token  (spi/reserve! control
                                      {:retained-bytes
                                       (+ 2048
                                          (* 2 (value/value-charge plan)))})]
             (try (let [owned (value/owned-copy plan #(jdbc/check! context))]
                    (swap! state assoc-in [:plans handle] owned)
                    (swap! reservations conj token))
                  (catch Throwable e (spi/release! token) (throw e)))
             {:id id
              :plan handle
              :covers (into #{} (map (comp :id :clause)) infos)
              :prefilters (into #{} (map :id) prefilters)
              :requires requires
              :columns columns
              :scope-id (:scope-id request)
              :completion :all-bindings
              :constraints constraints
              :access {:kind kind :anchor-clause (:id anchor)}
              :properties
              {:replay :identical :ordering [] :blocking-state :none}

              :estimate (estimate plan
                                  (get-in views
                                          [(:definition-fingerprint descriptor)
                                           :statistics]))
              :explain {:label (str (:label engine)
                                    (when (< 1 (count infos)) " fused")
                                    " table access")}}))
         (plans (:engine context) descriptor request))})))

(defn source
  "Reopen an accepted table mapping without I/O."
  [engine accepted profile]
  (let [profile (jdbc/profile! engine profile)]
    (->SQLSource engine
                 (descriptor engine (sm/compiled! engine accepted) profile)
                 profile)))
