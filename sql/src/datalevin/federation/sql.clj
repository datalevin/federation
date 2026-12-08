(ns ^:no-doc datalevin.federation.sql
  "Read-only table snapshots, scans, and key lookups for SQL adapters."
  (:require [clojure.string :as str]
            [datalevin.federation.entity-ref :as ref]
            [datalevin.federation.fingerprint :as fp]
            [datalevin.federation.mapping :as mapping]
            [datalevin.federation.sql.jdbc :as jdbc :refer [ensure! fail!]]
            [datalevin.federation.sql.mapping :as sm]
            [datalevin.query.source :as spi]
            [datalevin.query.source.value :as value])
  (:import [java.lang AutoCloseable]
           [java.sql ResultSet]
           [java.util UUID]
           [datalevin.utl QueryKey]))

(set! *warn-on-reflection* true)

(defn discover
  "Read column metadata and the primary key from [schema table] in a local file."
  [engine profile table]
  (jdbc/table! table)
  (with-open [connection (jdbc/connect! engine (jdbc/profile! engine profile))]
    ((:catalog! engine) {:connection connection :active (atom nil)} table nil)))

(def ^:private constraints {:max-binding-rows 1 :max-binding-bytes 262144 :max-request-binding-rows 1})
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
         ::profile (fp/accepted-fingerprint :definition [(:provider engine) profile])))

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

(defn- plans [descriptor request clause]
  (let [terms (:terms clause)
        attribute (second (nth terms 1))
        columns (pattern-columns descriptor clause)
        output (output-columns terms columns)
        base (merge (select-keys request (conj route-keys :bindings))
                    {:clause clause :attribute attribute :columns output
                     :definition-fingerprint (:definition-fingerprint descriptor)})
        identity? (= attribute (get-in descriptor [::accepted :identity :attribute]))]
    (mapv (fn [path]
            (merge base path {:id (keyword (name (:kind path)) (str (:id clause)))}))
          (remove nil? [{:kind :attribute-enumeration :requires []}
                        (lookup request (first terms) (first columns) :entity-lookup)
                        (when identity?
                          (lookup request (nth terms 2) (nth columns 2) :value-lookup))]))))

(defn- match-row [bindings terms fact]
  (reduce (fn [bound [[tag x] v]]
            (when bound
              (case tag
                :ignore bound
                :const (when (QueryKey/equiv x v) bound)
                :var (if (contains? bound x)
                       (when (if (contains? bindings x)
                               (QueryKey/equals (get bound x) v)
                               (QueryKey/equiv (get bound x) v))
                         bound)
                       (assoc bound x v))))) bindings (map vector terms fact)))

(defn- query-spec [engine {:keys [accepted]} {:keys [attribute kind key-value requires]} input maximum]
  (let [{:keys [table primary-key columns]} (:requirements accepted)
        attr-column (get-in accepted [:attributes attribute :extraction :expression 1])
        fields (cond-> primary-key attr-column (conj attr-column))
        types (mapv #((:logical-type engine) (get-in columns [% :sql-type])) fields)
        supplied (if (seq requires) (first (:values input)) key-value)
        key (case kind
              :entity-lookup (ref/key-tuple supplied)
              :value-lookup (if (= (count primary-key) 1) [supplied] supplied)
              nil)
        conditions (cond-> (if key (mapv #(str (jdbc/identifier %) " = ?") primary-key) [])
                     attr-column (conj (str (jdbc/identifier attr-column) " IS NOT NULL")))
        sql (str "SELECT " (str/join ", " (map #((:projection engine) %1 %2 maximum) fields types))
                 " FROM " (jdbc/relation table)
                 (when (seq conditions) (str " WHERE " (str/join " AND " conditions))))]
    {:sql sql :parameters key :types types :key-count (count primary-key) :identity? (nil? attr-column)
     :catalog (select-keys (:requirements accepted) (:catalog-keys engine))}))

(defn- active! [context state]
  (jdbc/check! context)
  (when (:closed? @state) (fail! :query-source/invalid :execution)))

(defn- next-row! [{:keys [context opened state spec plan bindings metrics make-ref]}]
  (let [{:keys [types key-count identity? catalog]} spec
        scalar (get-in context [:engine :scalar])
        ^ResultSet result (:result opened)
        {:keys [attribute clause columns]} plan]
    (loop []
      (active! context state)
      (let [{:keys [pending exhausted?]} @state]
        (cond
          pending pending
          exhausted? nil
          (.next result)
          (let [values (mapv #(scalar result %1 %2 catalog) (iterate inc 1) types)
                key (subvec values 0 key-count)
                v (if identity? (if (= 1 key-count) (first key) key) (peek values))
                fact [(make-ref key) attribute v]
                matched (match-row bindings (:terms clause) fact)]
            (swap! metrics update :read-rows inc)
            (if matched
              (let [row (mapv #(get matched (:variable %)) columns)]
                (swap! state assoc :pending row)
                row)
              (recur)))
          :else (do (swap! state assoc :exhausted? true) nil))))))

(def ^:private empty-vector-bytes (value/value-charge []))

(defn- fetch! [{:keys [context plan state metrics binding-id] :as cursor} max-rows max-bytes]
  (let [columns (:columns plan)
        charge #(if (some? binding-id)
                  (spi/batch-charge-bytes columns % (vec (repeat (count %) binding-id)))
                  (spi/batch-charge-bytes columns %))
        first-row (next-row! cursor)
        first-bytes (long (if first-row (charge [first-row]) (charge [])))
        window (if first-row (max first-bytes (min (long max-bytes) 65536)) first-bytes)
        _ (when (> first-bytes (long max-bytes))
            (throw (ex-info "SQL batch exceeds its byte budget"
                            {:error :query-source/limit :phase :batch :category :batch-bytes
                             :maximum max-bytes :attempted first-bytes})))
        reservation (when (pos? first-bytes)
                      (spi/reserve! (:control context) {:retained-bytes window :in-flight-batches 1}))]
    (try
      (let [[rows bytes]
            (if first-row
              (loop [rows [] bytes 0]
                (if (= (count rows) max-rows)
                  [rows bytes]
                  (if-let [row (next-row! cursor)]
                    (let [candidate (if (empty? rows) first-bytes
                                        (+ bytes (- (value/value-charge [row]) empty-vector-bytes)
                                           (if (some? binding-id)
                                             (- (value/value-charge [binding-id]) empty-vector-bytes) 0)))]
                      (if (> candidate window)
                        [rows bytes]
                        (do (swap! state assoc :pending nil)
                            (recur (conj rows row) (long candidate)))))
                    [rows bytes])))
              [[] first-bytes])]
        (active! context state)
        (swap! metrics #(-> % (update :batches inc) (update :rows + (count rows))
                            (update :charged-bytes + bytes)))
        (cond-> {:columns columns :rows rows :row-count (count rows) :byte-count bytes
                 :reservation reservation :exhausted? (boolean (:exhausted? @state))}
          (some? binding-id) (assoc :binding-ids (vec (repeat (count rows) binding-id)))))
      (catch Throwable e (when reservation (spi/release! reservation)) (throw e)))))

(defrecord Cursor [context opened plan spec bindings binding-id state metrics make-ref reservation on-close]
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
      (do (ensure! (and (vector? inputs) (= 1 (count inputs))) :open)
          (when (> (spi/binding-charge-bytes requires inputs)
                   (min (:max-binding-bytes constraints) (get-in request [:limits :binding-bytes])))
            (fail! :query-source/limit :open)))
      (ensure! (not (contains? open :bindings)) :open))
    (let [input (first inputs)
          maximum (get-in context [:profile :max-row-bytes])
          spec (query-spec (:engine context) view plan input maximum)
          token (spi/reserve! control {:retained-bytes (+ 4096 (* 8 maximum (count (:types spec)))
                                                         (* 2 (value/value-charge [plan inputs spec])))})]
      (try
        (let [bindings (into (:bindings plan) (map vector (map :variable requires) (:values input)))
              metrics (atom {:batches 0 :rows 0 :charged-bytes 0 :read-rows 0 :read-bytes nil
                             :external-requests 1 :elapsed-ns 0})
              opened (jdbc/execute! context :open (:sql spec) (:parameters spec))]
          (try
            (let [cursor (->Cursor context opened plan spec bindings (:binding-id input) (atom {}) metrics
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
        (jdbc/close! (:connection context))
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
          (jdbc/close! connection)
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
             (mapcat #(plans descriptor request %) (filter #(= :pattern (:kind %)) (:clauses request))))})))

(defn source
  "Reopen an accepted table mapping without I/O."
  [engine accepted profile]
  (let [profile (jdbc/profile! engine profile)]
    (->SQLSource engine (descriptor engine (sm/compiled! engine accepted) profile) profile)))
