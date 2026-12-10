(ns ^:no-doc datalevin.federation.sql
  "Read-only table snapshots, scans, and key lookups for SQL adapters."
  (:require [clojure.string :as str]
            [datalevin.federation.entity-ref :as ref]
            [datalevin.federation.fingerprint :as fp]
            [datalevin.federation.mapping :as mapping]
            [datalevin.federation.pattern :as pattern]
            [datalevin.federation.sql.jdbc :as jdbc :refer [ensure! fail!]]
            [datalevin.federation.sql.mapping :as sm]
            [datalevin.query.source :as spi]
            [datalevin.query.source.value :as value])
  (:import [java.lang AutoCloseable]
           [java.sql ResultSet]
           [java.util UUID]
           [datalevin.utl QueryKey$KeyMap]))

(set! *warn-on-reflection* true)

(defn discover
  "Read column metadata and the primary key from [schema table] in a local file."
  [engine profile table]
  (jdbc/table! table)
  (let [profile (jdbc/profile! engine profile)
        connection (jdbc/connect! engine profile)]
    (try
      ((:catalog! engine) {:connection connection :active (atom nil)} table nil)
      (finally (jdbc/disconnect! engine profile connection)))))

(def ^:private constraints {:max-binding-rows 256 :max-binding-bytes 262144 :max-request-binding-rows 256})
(def ^:private requests {:max-concurrent-requests 1 :rate-limit nil})
(def ^:private context-keys [:control :query-id :spi-version :features :authorization :consistency :limits])
(def ^:private route-keys [:region-id :source-symbol :scope-id])

(defn- estimate [dependent?]
  (assoc (zipmap (if dependent?
                  [:startup-ns :per-binding-ns :rows-per-binding :row-bytes :requests-per-open
                   :requests-per-binding :transfer-bytes-per-binding :peak-retained-bytes]
                  [:startup-ns :run-ns :rows :row-bytes :requests-per-open :transfer-bytes :peak-retained-bytes])
                (repeat nil))
         :confidence :unknown :provenance {:kind :unknown :id nil :observed-at-ms nil :valid-for-ms nil}))

(defn- descriptor [engine compiled profile]
  (assoc (mapping/compiled-source-info compiled (:compute-context-id profile))
         ::accepted (:accepted compiled)
         ;; Engine profile keys tune connection reuse, not what a query reads.
         ::profile (fp/accepted-fingerprint :definition [(:provider engine)
                                                         (apply dissoc profile (keys (:profile-defaults engine)))])))

(defn- pattern-columns [descriptor clause]
  (let [attribute (second (nth (:terms clause) 1))
        types (get-in descriptor [:pattern-contract :attributes attribute])]
    (when-not types (fail! :query-source/unsupported :planning))
    (mapv #(hash-map :type % :nullable? false) [(:entity-type types) :keyword (:value-type types)])))

(defn- output-columns [terms columns]
  (reduce (fn [result [[tag variable] column]]
            (if (and (= :var tag) (not-any? #(= variable (:variable %)) result))
              (conj result (assoc column :variable variable))
              result)) [] (map vector terms columns)))

(defn- lookup [request term column kind]
  (let [[tag x] term
        known? (or (= :const tag) (and (= :var tag) (contains? (:bindings request) x)))
        known (if (= :const tag) x (get (:bindings request) x))
        input (assoc column :variable x)]
    (cond
      (and known? (value/matches-type? (:type column) known))
      {:kind kind :key-value known :requires []}

      (and (= :var tag) (not known?) (some #{input} (:available-inputs request)))
      {:kind kind :requires [input]})))

(defn- value-filter
  "A known value of a non-identity attribute, as [value], when SQL equality on
  its type selects every row that Datalevin equality would. Collations may
  select more; pattern/match still decides each fact."
  [engine request term column]
  (let [[tag x] term
        known? (or (= :const tag) (and (= :var tag) (contains? (:bindings request) x)))
        known (if (= :const tag) x (get (:bindings request) x))]
    (when (and known? (contains? (:filter-types engine) (:type column))
               (value/matches-type? (:type column) known))
      [known])))

(defn- plans [engine descriptor request clause]
  (let [terms (:terms clause)
        attribute (second (nth terms 1))
        columns (pattern-columns descriptor clause)
        output (output-columns terms columns)
        identity? (= attribute (get-in descriptor [::accepted :identity :attribute]))
        base (merge (select-keys request (conj route-keys :bindings))
                    {:clause clause :attribute attribute :columns output
                     :definition-fingerprint (:definition-fingerprint descriptor)}
                    (when-let [v (and (not identity?) (value-filter engine request (nth terms 2) (nth columns 2)))]
                      {:value-filter v}))]
    (mapv (fn [path]
            (merge base path {:id (keyword (name (:kind path)) (str (:id clause)))}))
          (remove nil? [{:kind :attribute-enumeration :requires []}
                        (lookup request (first terms) (first columns) :entity-lookup)
                        (when identity?
                          (lookup request (nth terms 2) (nth columns 2) :value-lookup))]))))

(defn- key-condition [primary-key n]
  (let [one (str/join " AND " (map #(str (jdbc/identifier %) " = ?") primary-key))]
    (cond
      (= 1 n) one
      (= 1 (count primary-key))
      (str (jdbc/identifier (first primary-key)) " IN (" (str/join ", " (repeat n "?")) ")")
      :else (str "(" (str/join " OR " (repeat n (str "(" one ")"))) ")"))))

(defn- fields
  "Selected columns, their logical types, and whether keys are selected."
  [engine {:keys [accepted]} {:keys [attribute clause]}]
  (let [{:keys [primary-key columns]} (:requirements accepted)
        attr-column (get-in accepted [:attributes attribute :extraction :expression 1])
        ;; A scan of `[_ attr ?v]` needs neither key columns nor entity refs.
        key? (or (nil? attr-column) (not= :ignore (ffirst (:terms clause))))
        names (cond-> (if key? primary-key []) attr-column (conj attr-column))]
    {:names names :key? key? :attr-column attr-column
     :types (mapv #((:logical-type engine) (get-in columns [% :sql-type])) names)}))

(defn- query-spec [engine {:keys [accepted] :as view} {:keys [value-filter] :as plan} keys maximum]
  (let [{:keys [table primary-key]} (:requirements accepted)
        {:keys [names types key? attr-column]} (fields engine view plan)
        attr (when attr-column (jdbc/identifier attr-column))
        conditions (cond-> (if (seq keys) [(key-condition primary-key (count keys))] [])
                     attr (conj (str attr (if value-filter " = ?" " IS NOT NULL"))))
        sql (str "SELECT " (str/join ", " (map #((:projection engine) %1 %2 maximum) names types))
                 " FROM " (jdbc/relation table)
                 (when (seq conditions) (str " WHERE " (str/join " AND " conditions))))]
    {:sql sql :parameters (cond-> (into [] cat keys) (and attr value-filter) (into value-filter))
     :types types :key-count (if key? (count primary-key) 0)
     :identity? (nil? attr-column) :catalog (select-keys (:requirements accepted) (:catalog-keys engine))}))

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
                    {:binding-id binding-id :bindings bindings
                     ;; An entity lookup returns the supplied reference itself.
                     :entity (when (= :entity-lookup kind) supplied)})]
    (cond
      (seq requires)
      (let [variables (mapv :variable requires)
            index (QueryKey$KeyMap. (count inputs))
            keys (mapv (fn [{:keys [binding-id values]}]
                         (let [supplied (first values)
                               key (lookup-key kind key-count supplied)
                               bindings (into (:bindings plan) (map vector variables values))]
                           (.put index key (conj (or (.get index key) []) (candidate binding-id bindings supplied)))
                           key)) inputs)]
        {:keys keys :index index})

      (= :attribute-enumeration kind)
      {:scan [(candidate nil (:bindings plan) nil)]}

      :else
      (let [key (lookup-key kind key-count key-value)
            index (doto (QueryKey$KeyMap. 1) (.put key [(candidate nil (:bindings plan) key-value)]))]
        {:keys [key] :index index}))))

(defn- active! [context state]
  (jdbc/check! context)
  (when (:closed? @state) (fail! :query-source/invalid :execution)))

(defn- row-entries
  "Match one fetched row against its candidate bindings: [[row binding-id] ...]."
  [{:keys [plan spec routes make-ref]} values]
  (let [{:keys [key-count identity?]} spec
        {:keys [attribute clause columns]} plan
        terms (:terms clause)
        value-term [(nth terms 2)]
        key (when (pos? (long key-count)) (subvec values 0 key-count))
        v (if identity? (if (= 1 key-count) (first key) key) (peek values))
        candidates (if-let [^QueryKey$KeyMap index (:index routes)] (.get index key) (:scan routes))
        entity? (not= :ignore (ffirst terms))
        built (volatile! nil)]
    (into []
          (keep (fn [{:keys [binding-id bindings entity]}]
                  ;; Test the value before paying for an entity reference.
                  (when (pattern/match bindings value-term [v])
                    (let [e (when entity?
                              (or entity @built (vreset! built (make-ref key))))]
                      (when-let [matched (pattern/match bindings terms [e attribute v])]
                        [(mapv #(get matched (:variable %)) columns) binding-id])))))
          candidates)))

(defn- next-entry! [{:keys [context opened state spec metrics] :as cursor}]
  (let [{:keys [types catalog]} spec
        scalar (get-in context [:engine :scalar])
        n (count types)
        ^ResultSet result (:result opened)]
    (loop []
      (active! context state)
      (let [{:keys [queue exhausted?]} @state]
        (cond
          (seq queue) (peek queue)
          exhausted? nil
          (.next result)
          (let [values (loop [i 0 values (transient [])]
                         (if (= i n)
                           (persistent! values)
                           (recur (inc i) (conj! values (scalar result (inc i) (nth types i) catalog)))))
                entries (row-entries cursor values)]
            (swap! metrics update :read-rows inc)
            (when (seq entries)
              (swap! state assoc :queue (into clojure.lang.PersistentQueue/EMPTY entries)))
            (recur))
          :else (do (swap! state assoc :exhausted? true) nil))))))

(def ^:private empty-vector-bytes (value/value-charge []))

(defn- window-cap
  "Bytes a batch may reserve: a sixteenth of the query's retained-memory
  budget, so in-flight batches leave room for query state, but at least 64 KiB."
  ^long [request]
  (max 65536 (quot (long (get-in request [:limits :retained-bytes] 0)) 16)))

(defn- fetch! [{:keys [context plan state metrics dependent? window] :as cursor} max-rows max-bytes]
  (let [columns (:columns plan)
        first-entry (next-entry! cursor)
        charge (fn [rows ids] (if dependent? (spi/batch-charge-bytes columns rows ids)
                                  (spi/batch-charge-bytes columns rows)))
        first-bytes (long (if first-entry
                            (charge [(first first-entry)] [(second first-entry)])
                            (charge [] [])))
        window (if first-entry (max first-bytes (min (long max-bytes) (long window))) first-bytes)
        _ (when (> first-bytes (long max-bytes))
            (throw (ex-info "SQL batch exceeds its byte budget"
                            {:error :query-source/limit :phase :batch :category :batch-bytes
                             :maximum max-bytes :attempted first-bytes})))
        reservation (when (pos? first-bytes)
                      (spi/reserve! (:control context) {:retained-bytes window :in-flight-batches 1}))]
    (try
      (let [[rows ids bytes]
            (if first-entry
              (loop [rows [] ids [] bytes 0]
                (if (= (count rows) max-rows)
                  [rows ids bytes]
                  (if-let [[row binding-id] (next-entry! cursor)]
                    (let [candidate (if (empty? rows) first-bytes
                                        (+ bytes (- (value/value-charge [row]) empty-vector-bytes)
                                           (if dependent?
                                             (- (value/value-charge [binding-id]) empty-vector-bytes) 0)))]
                      (if (> candidate window)
                        [rows ids bytes]
                        (do (swap! state update :queue pop)
                            (recur (conj rows row) (conj ids binding-id) (long candidate)))))
                    [rows ids bytes])))
              [[] [] first-bytes])
            {:keys [exhausted? queue]} @state]
        (active! context state)
        (swap! metrics #(-> % (update :batches inc) (update :rows + (count rows))
                            (update :charged-bytes + bytes)))
        (cond-> {:columns columns :rows rows :row-count (count rows) :byte-count bytes
                 :reservation reservation :exhausted? (boolean (and exhausted? (empty? queue)))}
          dependent? (assoc :binding-ids ids)))
      (catch Throwable e (when reservation (spi/release! reservation)) (throw e)))))

(defrecord Cursor [context opened plan spec routes dependent? window state metrics make-ref reservation on-close]
  spi/IQuerySourceCursor
  (-next-batch! [this {:keys [control max-rows max-bytes]}]
    (ensure! (and (identical? (:control context) control) (pos-int? max-rows) (pos-int? max-bytes)) :fetch)
    (let [started (System/nanoTime)]
      (try (jdbc/call! context :fetch #(fetch! this max-rows max-bytes))
           (finally (swap! metrics update :elapsed-ns + (- (System/nanoTime) started))))))
  (-cursor-metrics [_] @metrics)
  (-close-cursor! [_]
    (let [[before _] (swap-vals! state (constantly {:closed? true}))]
      (when-not (:closed? before)
        (jdbc/close-result! (:active context) opened)
        (spi/release! reservation)
        (on-close)))
    nil))

(defn- open-cursor! [{:keys [context state views request]} open]
  (active! context state)
  (let [control (:control context)
        plan (get-in @state [:plans (:plan open)])
        fp (:definition-fingerprint open)
        view (get views fp)
        requires (:requires plan)
        inputs (:bindings open)]
    (when-not view (fail! :query-source/stale-definition :open))
    (ensure! (and plan (= fp (:definition-fingerprint plan)) (= (:alternative-id open) (:id plan))
                  (= (select-keys open route-keys) (select-keys plan route-keys))
                  (= (select-keys open context-keys) (select-keys request context-keys))
                  (nil? (:cursor @state))) :open)
    (if (seq requires)
      (do (ensure! (and (vector? inputs) (<= 1 (count inputs) (:max-binding-rows constraints))
                        (every? (fn [{:keys [binding-id values]}]
                                  (and (int? binding-id) (vector? values) (= (count requires) (count values))))
                                inputs)) :open)
          (when (> (spi/binding-charge-bytes requires inputs)
                   (min (:max-binding-bytes constraints) (get-in request [:limits :binding-bytes])))
            (fail! :query-source/limit :open)))
      (ensure! (not (contains? open :bindings)) :open))
    (let [maximum (long (get-in context [:profile :max-row-bytes]))
          key-count (count (get-in view [:accepted :requirements :primary-key]))
          ;; Only TEXT/BLOB-like values can approach max-row-bytes. One read
          ;; holds the transferred bytes and the decoded value.
          read-bytes (reduce + (map #(if (#{:string :bytes} %) (* 4 maximum) 64)
                                    (:types (fields (:engine context) view plan))))
          token (spi/reserve! control {:retained-bytes (+ 4096 read-bytes (* 256 (count inputs))
                                                         (* 3 (value/value-charge [plan inputs])))})]
      (try
        (let [routes (routes plan key-count inputs)
              spec (query-spec (:engine context) view plan (:keys routes) maximum)
              metrics (atom {:batches 0 :rows 0 :charged-bytes 0 :read-rows 0 :read-bytes nil
                             :external-requests 1 :elapsed-ns 0})
              opened (jdbc/execute! context :open (:sql spec) (:parameters spec))]
          (try
            (let [cursor (->Cursor context opened plan spec routes (boolean (seq requires)) (window-cap request) (atom {}) metrics
                                   (:make-ref view) token #(swap! state dissoc :cursor))]
              (swap! state assoc :cursor cursor)
              cursor)
            (catch Throwable e (jdbc/close-result! (:active context) opened) (throw e))))
        (catch Throwable e (spi/release! token) (throw e))))))

(defrecord Session [views request context info state reservations registration]
  spi/IQuerySourceSession
  (-session-info [_] info)
  (-open-cursor [this open] (open-cursor! this open))
  (-cancel-session! [_ _] (jdbc/interrupt! (:active context)) nil)
  (-close-session! [_]
    (let [[before _] (swap-vals! state (constantly {:closed? true}))]
      (when-not (:closed? before)
        (when-let [cursor (:cursor before)] (spi/-close-cursor! cursor))
        (spi/unregister-cancel! registration)
        (jdbc/disconnect! (:engine context) (:profile context) (:connection context))
        (jdbc/close! (:limiter context))
        (run! spi/release! @reservations)))
    nil))

(defn- prepare-views! [engine owner profile descriptors]
  (into {}
        (map (fn [d]
               (let [accepted (::accepted d)
                     compiled (sm/compiled! engine accepted)]
                 (ensure! (and (= (:source-instance-id d) (:source-instance-id owner))
                               (= d (descriptor engine compiled profile))) :acquisition)
                 [(:definition-fingerprint d)
                  {:accepted accepted :descriptor d
                   :make-ref (ref/reference-constructor (get-in accepted [:identity :type]) ref/codec-limits)}])))
        descriptors))

(defn- acquire! [engine owner profile request]
  (let [control (:control request)
        descriptors (:source-descriptors request)
        _ (ensure! (and (= 2 (:spi-version request)) (= #{} (:features request))
                        (#{:snapshot :statement :best-effort} (:consistency request))
                        (some #{owner} descriptors)) :acquisition)
        token (spi/reserve! control {:retained-bytes (+ 32768 (* 4 (value/value-charge descriptors)))})
        opened (atom {})
        active (atom nil)]
    (try
      (let [views (prepare-views! engine owner profile descriptors)
            limiter (spi/request-limiter control requests)
            _ (swap! opened assoc :limiter limiter)
            connection (with-open [^AutoCloseable _ (spi/acquire-request! limiter)] (jdbc/connect! engine profile))
            _ (swap! opened assoc :connection connection)
            registration (spi/register-cancel! control (fn [_] (jdbc/interrupt! active)))
            _ (swap! opened assoc :registration registration)
            context {:control control :active active :limiter limiter :connection connection
                     :profile profile :engine engine}
            id (UUID/randomUUID)]
        (doseq [{:keys [accepted]} (vals views)]
          (let [{:keys [table columns] :as requirements} (:requirements accepted)]
            (when-not (= requirements ((:catalog! engine) context table (keys columns)))
              (fail! :query-source/stale-definition :acquisition))
            (when-let [verify! (:verify! engine)] (verify! context requirements))))
        (jdbc/check! context)
        (->Session views request context
                   (merge (select-keys owner [:source-instance-id :compute-context-id])
                          {:spi-version 2 :features #{} :consistency :snapshot :session-id id
                           :data-version id :authorization-token (:provider engine)
                           :acquired-at-ms (System/currentTimeMillis)
                           :consumption {:opens :many :max-open-cursors 1} :request-constraints requests})
                   (atom {:plans {}}) (atom [token]) registration))
      (catch Throwable e
        (let [{:keys [limiter connection registration]} @opened]
          (when registration (spi/unregister-cancel! registration))
          (jdbc/disconnect! engine profile connection)
          (jdbc/close! limiter)
          (spi/release! token))
        (throw e)))))

(defrecord SQLSource [engine descriptor profile]
  spi/IQuerySource
  (-source-info [_] descriptor)
  (-open-session [_ request] (acquire! engine descriptor profile request))
  (-plan-source [_ session request]
    (let [{:keys [context state views reservations]} session
          control (:control context)]
      (active! context state)
      (ensure! (and (= descriptor (:source-descriptor request)
                       (get-in views [(:definition-fingerprint descriptor) :descriptor]))
                    (identical? control (:control request))
                    (= (:query-id (:request session)) (:query-id request))
                    (= (:scope-id request) (get-in descriptor [:scope :id]))) :planning)
      {:alternatives
       (mapv (fn [{:keys [id clause requires columns kind] :as plan}]
               (let [handle (Object.)
                     token (spi/reserve! control {:retained-bytes (+ 2048 (* 2 (value/value-charge plan)))})]
                 (try
                   (let [owned (value/owned-copy plan #(jdbc/check! context))]
                     (swap! state assoc-in [:plans handle] owned)
                     (swap! reservations conj token))
                   (catch Throwable e (spi/release! token) (throw e)))
                 {:id id :plan handle :covers #{(:id clause)} :prefilters #{}
                  :requires requires :columns columns :scope-id (:scope-id request)
                  :completion :all-bindings :constraints constraints
                  :access {:kind kind :anchor-clause (:id clause)}
                  :properties {:replay :identical :ordering [] :blocking-state :none}
                  :estimate (estimate (boolean (seq requires)))
                  :explain {:label (str (:label engine) " table access")}}))
             (mapcat #(plans engine descriptor request %) (filter #(= :pattern (:kind %)) (:clauses request))))})))

(defn source
  "Reopen an accepted table mapping without I/O."
  [engine accepted profile]
  (let [profile (jdbc/profile! engine profile)]
    (->SQLSource engine (descriptor engine (sm/compiled! engine accepted) profile) profile)))
