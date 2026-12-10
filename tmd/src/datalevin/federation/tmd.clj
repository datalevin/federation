(ns datalevin.federation.tmd
  "Columnar tech.ml.dataset snapshots for Datalevin queries."
  (:require [datalevin.federation.mapping :as mapping]
            [datalevin.federation.tmd.mapping :as tm :refer [ensure! fail!]]
            [datalevin.federation.tmd.snapshot :as snapshot]
            [datalevin.query.source :as spi]
            [datalevin.query.source.value :as value])
  (:import [java.util UUID]
           [datalevin.utl QueryKey]))

(def accept-mapping
  "Accept a declared dataset key and column mappings without reading data."
  tm/accept-mapping)

(def ^:private constraints {:max-binding-rows 256 :max-binding-bytes 262144 :max-request-binding-rows 256})
(def ^:private request-constraints {:max-concurrent-requests 1 :rate-limit nil})
(def ^:private context-keys [:control :query-id :spi-version :features :authorization :consistency :limits])
(def ^:private route-keys [:region-id :source-symbol :scope-id])

(defn- estimate [dependent?]
  (assoc (zipmap (if dependent?
                   [:startup-ns :per-binding-ns :rows-per-binding :row-bytes :requests-per-open
                    :requests-per-binding :transfer-bytes-per-binding :peak-retained-bytes]
                   [:startup-ns :run-ns :rows :row-bytes :requests-per-open :transfer-bytes :peak-retained-bytes])
                 (repeat nil))
         :confidence :unknown :provenance {:kind :unknown :id nil :observed-at-ms nil :valid-for-ms nil}))

(defn- active! [state control]
  (spi/check-active! control)
  (when (:cancelled? @state) (fail! :query-source/cancelled :execution))
  (when (:closed? @state) (fail! :query-source/invalid :execution)))

(defn- term-columns [descriptor attribute]
  (let [{:keys [entity-type value-type] :as types} (get-in descriptor [:pattern-contract :attributes attribute])]
    (when-not types (fail! :query-source/unsupported :planning))
    (mapv #(hash-map :type % :nullable? false) [entity-type :keyword value-type])))

(defn- output-columns [terms columns]
  (reduce (fn [result [[tag variable] column]]
            (if (and (= :var tag) (not-any? #(= variable (:variable %)) result))
              (conj result (assoc column :variable variable))
              result)) [] (map vector terms columns)))

(defn- lookup
  "A key lookup through the term, when a constant, planning binding, or
  dependent input supplies its value."
  [request term column kind]
  (let [[tag x] term
        known? (or (= :const tag) (and (= :var tag) (contains? (:bindings request) x)))
        known (if (= :const tag) x (get (:bindings request) x))
        input (assoc column :variable x)]
    (cond
      (and known? (value/matches-type? (:type column) known))
      {:kind kind :key-value known :requires []}

      (and (= :var tag) (not known?) (some #{input} (:available-inputs request)))
      {:kind kind :requires [input]})))

(defn- plans [descriptor identity-attribute request {:keys [id terms]}]
  (let [attribute (second (nth terms 1))
        columns (term-columns descriptor attribute)
        base (merge (select-keys request (conj route-keys :bindings))
                    {:anchor id :terms terms :attribute attribute :columns (output-columns terms columns)})]
    (mapv (fn [path] (merge base path {:id (keyword (str "dataset-" (name (:kind path))) (str id))}))
          (remove nil? [{:kind :attribute-enumeration :requires []}
                        (lookup request (first terms) (first columns) :entity-lookup)
                        (when (= attribute identity-attribute)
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

(defn- candidate [binding-id bindings kind supplied]
  ;; A row found through a reference denotes that reference exactly.
  {:binding-id binding-id :bindings bindings :entity (when (= :entity-lookup kind) supplied)})

(defn- tasks
  "The rows a cursor visits: every row for a scan, or the indexed rows of the
  supplied keys, each with the bindings that may produce facts from it."
  [{:keys [row-of-ref row-of-value]} {:keys [kind requires key-value bindings]} inputs]
  (let [row-of (if (= :entity-lookup kind) row-of-ref row-of-value)
        task (fn [binding-id bindings supplied]
               (when-let [row (row-of supplied)]
                 [row [(candidate binding-id bindings kind supplied)]]))]
    (cond
      (= :attribute-enumeration kind) nil
      (seq requires)
      (let [variables (mapv :variable requires)]
        (into [] (keep (fn [{:keys [binding-id values]}]
                         (task binding-id (into bindings (map vector variables values)) (first values))))
              inputs))
      :else (into [] (keep identity) [(task nil bindings key-value)]))))

(defn- row-projector [{:keys [readers read-key make-ref]} identity-attribute
                      {:keys [attribute columns terms bindings]} check!]
  (let [identity? (= attribute identity-attribute)
        read-value (get readers attribute)
        value-term [(nth terms 2)]
        entity? (not= :ignore (ffirst terms))
        scan [(candidate nil bindings nil nil)]]
    (fn [row candidates]
      (let [key (when identity? (read-key row))
            v (if identity? (if (= 1 (count key)) (first key) key) (read-value row check!))
            built (volatile! nil)]
        (when (some? v)
          (into []
                (keep (fn [{:keys [binding-id bindings entity]}]
                        ;; Test the value before paying for an entity reference.
                        (when (match-row bindings value-term [v])
                          (let [e (when entity?
                                    (or entity @built (vreset! built (make-ref (or key (read-key row))))))]
                            (when-let [matched (match-row bindings terms [e attribute v])]
                              [(mapv matched (map :variable columns)) binding-id])))))
                (or candidates scan)))))))

(defn- next-entry! [{:keys [project tasks n state session-state metrics control]}]
  (let [project @project]
    (loop []
      (active! session-state control)
      (let [{:keys [queue index]} @state
            index (long index)]
        (cond
          (seq queue) (peek queue)
          (= index n) nil
          :else
          (let [[row candidates] (if tasks (nth tasks index) [index nil])
                entries (project row candidates)]
            (swap! metrics update :read-rows inc)
            (swap! state assoc :index (inc index)
                   :queue (when (seq entries) (into clojure.lang.PersistentQueue/EMPTY entries)))
            (recur)))))))

(def ^:private empty-vector-bytes (value/value-charge []))

(defn- window-cap
  "Bytes a batch may reserve: a sixteenth of the query's retained-memory
  budget, so in-flight batches leave room for query state, but at least 64 KiB."
  ^long [request]
  (max 65536 (quot (long (get-in request [:limits :retained-bytes] 0)) 16)))

(defn- fetch! [{:keys [columns state session-state control metrics n dependent? window-cap] :as cursor} max-rows max-bytes]
  (let [check! #(active! session-state control)
        observe! (fn [_] (check!))
        first-entry (next-entry! cursor)
        ;; Charge the detached rows. A borrowed subvector may pin its parent.
        row-charge (fn [[row binding-id]]
                     (+' (- (value/copy-charge [row] observe!) empty-vector-bytes)
                         (if dependent? (- (value/value-charge [binding-id]) empty-vector-bytes) 0)))
        ;; Mirrors batch-charge-bytes; a dependent batch adds its ID vector.
        first-charge (cond
                       first-entry (+' 64 (value/value-charge columns) empty-vector-bytes
                                       (if dependent? (+ 64 empty-vector-bytes) 0) (row-charge first-entry))
                       dependent? (spi/batch-charge-bytes columns [] [])
                       :else 0)
        _ (when (> first-charge max-bytes)
            (throw (ex-info "Dataset batch exceeds its byte budget"
                            {:error :query-source/limit :phase :batch :category :batch-bytes
                             :maximum max-bytes :attempted first-charge})))
        window (max (long first-charge) (min (long max-bytes) (long window-cap)))
        reservation (when (pos? first-charge)
                      (spi/reserve! control {:retained-bytes window :in-flight-batches 1}))]
    (try
      (let [[rows ids]
            (if first-entry
              (loop [rows [] ids [] bytes 0]
                (if (= (count rows) max-rows)
                  [rows ids]
                  (if-let [entry (next-entry! cursor)]
                    (let [candidate (if (empty? rows) first-charge (+' bytes (row-charge entry)))]
                      (if (> candidate window)
                        [rows ids]
                        (let [owned (value/owned-copy (first entry) check!)]
                          (swap! state update :queue pop)
                          (recur (conj rows owned) (conj ids (second entry)) (long candidate)))))
                    [rows ids])))
              [[] []])
            bytes (if dependent?
                    (spi/batch-charge-bytes columns rows ids)
                    (value/batch-charge-bytes columns rows observe!))
            {:keys [index queue]} @state
            exhausted? (and (= n index) (empty? queue))]
        (check!)
        (swap! metrics #(-> % (update :batches inc) (update :rows + (count rows))
                            (update :charged-bytes + bytes)))
        (cond-> {:columns columns :rows rows :row-count (count rows) :byte-count bytes
                 :reservation reservation :exhausted? exhausted?}
          dependent? (assoc :binding-ids ids)))
      (catch Throwable e (when reservation (spi/release! reservation)) (throw e)))))

(defrecord Cursor [control project tasks columns n dependent? window-cap state session-state metrics reservation on-close]
  spi/IQuerySourceCursor
  (-next-batch! [this request]
    (let [{:keys [max-rows max-bytes]} request
          started (System/nanoTime)]
      (ensure! (and (identical? control (:control request)) (pos-int? max-rows) (pos-int? max-bytes)) :fetch)
      (active! state control)
      (try (fetch! this max-rows max-bytes)
           (finally (swap! metrics update :elapsed-ns + (- (System/nanoTime) started))))))
  (-cursor-metrics [_] @metrics)
  (-close-cursor! [_]
    (let [[before _] (swap-vals! state (constantly {:closed? true}))]
      (when-not (:closed? before)
        (reset! project nil)
        (spi/release! reservation)
        (on-close)))
    nil))

(defrecord Session [descriptor identity-attribute pinned request info state reservations]
  spi/IQuerySourceSession
  (-session-info [_] info)
  (-open-cursor [_ open]
    (let [control (:control request)]
      (active! state control)
      (when-not (= (:definition-fingerprint descriptor) (:definition-fingerprint open))
        (fail! :query-source/stale-definition :open))
      (let [plan (get-in @state [:plans (:plan open)])
            requires (:requires plan)
            inputs (:bindings open)]
        (ensure! (and plan (= (:id plan) (:alternative-id open))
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
        (let [data @pinned
              token (spi/reserve! control {:retained-bytes (+ 4096 (* 2 (:ref-bytes data))
                                                             (* 3 (value/value-charge inputs)))})]
          (try
            (let [tasks (tasks data plan inputs)
                  cursor (->Cursor control (atom (row-projector data identity-attribute plan #(active! state control)))
                                   tasks (:columns plan) (if tasks (count tasks) (:rows data))
                                   (boolean (seq requires)) (window-cap request) (atom {:index 0}) state
                                   (atom {:batches 0 :rows 0 :charged-bytes 0 :read-rows 0 :read-bytes nil
                                          :external-requests 0 :elapsed-ns 0}) token
                                   #(swap! state dissoc :cursor))]
              (swap! state assoc :cursor cursor)
              cursor)
            (catch Throwable e (spi/release! token) (throw e)))))))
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
      (ensure! (and (= 2 (:spi-version request)) (= #{} (:features request))
                    (#{:snapshot :statement :best-effort} (:consistency request))
                    (seq (:source-descriptors request))
                    (every? #(= descriptor %) (:source-descriptors request))) :acquisition)
      (let [reservation (spi/reserve! control {:retained-bytes (+ (:bytes data) (value/value-charge descriptor))})]
        (try
          (->Session descriptor identity-attribute (atom data) request
                     (merge (select-keys descriptor [:source-instance-id :compute-context-id])
                            {:spi-version 2 :features #{} :consistency :snapshot :session-id (UUID/randomUUID)
                             :data-version (:version data) :authorization-token :tmd-caller
                             :acquired-at-ms (System/currentTimeMillis)
                             :consumption {:opens :many :max-open-cursors 1}
                             :request-constraints request-constraints})
                     (atom {:plans {}}) (atom [reservation]))
          (catch Throwable e (spi/release! reservation) (throw e))))))
  (-plan-source [_ {:keys [state reservations] :as session} request]
    (let [control (:control request)]
      (active! state control)
      (ensure! (and (= descriptor (:source-descriptor request) (:descriptor session))
                    (identical? control (get-in session [:request :control]))
                    (= (:query-id request) (get-in session [:request :query-id]))
                    (= (:scope-id request) (get-in descriptor [:scope :id]))) :planning)
      {:alternatives
       (mapv (fn [{:keys [id kind anchor requires columns] :as plan}]
               (let [handle (Object.)
                     reservation (spi/reserve! control {:retained-bytes (+ 2048 (* 2 (value/value-charge plan)))})]
                 (try
                   (swap! state assoc-in [:plans handle] (value/owned-copy plan #(spi/check-active! control)))
                   (swap! reservations conj reservation)
                   {:id id :plan handle :covers #{anchor} :prefilters #{} :requires requires
                    :columns columns :scope-id (:scope-id request) :completion :all-bindings
                    :constraints constraints :estimate (estimate (boolean (seq requires)))
                    :access {:kind kind :anchor-clause anchor}
                    :properties {:replay :identical :ordering [] :blocking-state :none}
                    :explain {:label (if (= :attribute-enumeration kind)
                                       "tech.ml.dataset column scan"
                                       "tech.ml.dataset key lookup")}}
                   (catch Throwable e (spi/release! reservation) (throw e)))))
             (mapcat #(plans descriptor identity-attribute request %)
                     (filter #(= :pattern (:kind %)) (:clauses request))))})))

(defn source
  "Create a reusable source for a caller-owned :dataset and validate its keys.
  Supply a :compute-context-id in the profile. Keep the dataset backing stable
  and open while the source is in use."
  [accepted {:keys [dataset compute-context-id] :as profile}]
  (ensure! (and (map? profile) (= #{:dataset :compute-context-id} (set (keys profile)))
                (some? compute-context-id)) :profile)
  (let [compiled (tm/compiled! accepted)
        descriptor (mapping/compiled-source-info compiled compute-context-id)
        data (snapshot/capture! dataset accepted)]
    (->DatasetSource (assoc descriptor ::capture-id (:version data))
                     (get-in accepted [:identity :attribute]) data)))
