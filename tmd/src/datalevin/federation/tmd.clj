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
(def ^:private estimate
  {:startup-ns nil :run-ns nil :rows nil :row-bytes nil :requests-per-open nil
   :transfer-bytes nil :peak-retained-bytes nil :confidence :unknown
   :provenance {:kind :unknown :id nil :observed-at-ms nil :valid-for-ms nil}})

(defn- active! [state control]
  (spi/check-active! control)
  (when (:cancelled? @state) (fail! :query-source/cancelled :execution))
  (when (:closed? @state) (fail! :query-source/invalid :execution)))

(defn- pattern-columns [descriptor attribute terms]
  (let [{:keys [entity-type value-type] :as types} (get-in descriptor [:pattern-contract :attributes attribute])]
    (when-not types (fail! :query-source/unsupported :planning))
    (reduce (fn [columns [[tag variable] type]]
              (if (and (= :var tag) (not-any? #(= variable (:variable %)) columns))
                (conj columns {:variable variable :type type :nullable? false})
                columns)) [] (map vector terms [entity-type :keyword value-type]))))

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

(defn- row-projector [{:keys [readers read-key make-ref]} identity-attribute
                      {:keys [attribute columns terms bindings]} check!]
  (let [identity? (= attribute identity-attribute)
        read-value (get readers attribute)
        variables (mapv :variable columns)]
    (fn [row]
      (let [key (when identity? (read-key row))
            v (if identity? (if (= 1 (count key)) (first key) key) (read-value row check!))]
        (when (some? v)
          (when-let [matched (match-row bindings terms [(make-ref (or key (read-key row))) attribute v])]
            (mapv matched variables)))))))

(defn- next-row! [{:keys [project n state session-state metrics control]}]
  (let [project @project]
    (loop [index (long (:index @state))]
      (active! session-state control)
      (cond
        (:pending @state) (:pending @state)
        (= index n) (do (swap! state assoc :index index) nil)
        :else
        (let [row (project index)]
          (swap! metrics update :read-rows inc)
          (if row
            (do (swap! state assoc :pending row :index (inc index)) row)
            (recur (inc index))))))))

(def ^:private empty-vector-bytes (value/value-charge []))

(defn- fetch! [{:keys [columns state session-state control metrics n] :as cursor} max-rows max-bytes]
  (let [check! #(active! session-state control)
        observe! (fn [_] (check!))
        first-row (next-row! cursor)
        ;; Charge the detached rows. A borrowed subvector may pin its parent.
        row-charge #(- (value/copy-charge [%] observe!) empty-vector-bytes)
        first-charge (if first-row (+' 64 (value/value-charge columns) empty-vector-bytes
                                       (row-charge first-row)) 0)
        _ (when (> first-charge max-bytes)
            (throw (ex-info "Dataset batch exceeds its byte budget"
                            {:error :query-source/limit :phase :batch :category :batch-bytes
                             :maximum max-bytes :attempted first-charge})))
        window (max (long first-charge) (min (long max-bytes) 65536))
        reservation (when first-row (spi/reserve! control {:retained-bytes window :in-flight-batches 1}))]
    (try
      (let [rows
            (if first-row
              (loop [rows [] bytes 0]
                (if (= (count rows) max-rows)
                  rows
                  (if-let [row (next-row! cursor)]
                    (let [candidate (if (empty? rows) first-charge (+' bytes (row-charge row)))]
                      (if (> candidate window)
                        rows
                        (let [owned (value/owned-copy row check!)]
                          (swap! state assoc :pending nil)
                          (recur (conj rows owned) (long candidate)))))
                    rows)))
              [])
            bytes (value/batch-charge-bytes columns rows observe!)
            exhausted? (and (= n (:index @state)) (nil? (:pending @state)))]
        (check!)
        (swap! metrics #(-> % (update :batches inc) (update :rows + (count rows))
                            (update :charged-bytes + bytes)))
        {:columns columns :rows rows :row-count (count rows) :byte-count bytes
         :reservation reservation :exhausted? exhausted?})
      (catch Throwable e (when reservation (spi/release! reservation)) (throw e)))))

(defrecord Cursor [control project columns n state session-state metrics reservation on-close]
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
      (let [plan (get-in @state [:plans (:plan open)])]
        (ensure! (and plan (= (:id plan) (:alternative-id open))
                      (= (select-keys open route-keys) (select-keys plan route-keys))
                      (= (select-keys open context-keys) (select-keys request context-keys))
                      (not (contains? open :bindings)) (nil? (:cursor @state))) :open)
        (let [data @pinned
              token (spi/reserve! control {:retained-bytes (+ 4096 (* 2 (:ref-bytes data)))})]
          (try
            (let [cursor (->Cursor control (atom (row-projector data identity-attribute plan #(active! state control)))
                                  (:columns plan) (:rows data) (atom {:index 0}) state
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
       (mapv (fn [{:keys [id terms]}]
               (let [attribute (second (nth terms 1))
                     columns (pattern-columns descriptor attribute terms)
                     alternative (keyword "dataset-scan" (str id))
                     plan (merge (select-keys request (conj route-keys :bindings))
                                 {:id alternative :terms terms :attribute attribute :columns columns})
                     handle (Object.)
                     reservation (spi/reserve! control {:retained-bytes (+ 2048 (* 2 (value/value-charge plan)))})]
                 (try
                   (swap! state assoc-in [:plans handle] (value/owned-copy plan #(spi/check-active! control)))
                   (swap! reservations conj reservation)
                   {:id alternative :plan handle :covers #{id} :prefilters #{} :requires []
                    :columns columns :scope-id (:scope-id request) :completion :all-bindings
                    :constraints constraints :estimate estimate
                    :access {:kind :attribute-enumeration :anchor-clause id}
                    :properties {:replay :identical :ordering [] :blocking-state :none}
                    :explain {:label "tech.ml.dataset column scan"}}
                   (catch Throwable e (spi/release! reservation) (throw e)))))
             (filter #(= :pattern (:kind %)) (:clauses request)))})))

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
