(ns datalevin.federation.postgres
  "Read-only PostgreSQL relations with validated keys and replayable snapshot
  sessions."
  (:require
   [clojure.string :as str]
   [datalevin.federation.mapping :as mapping]
   [datalevin.federation.postgres.captured :as captured]
   [datalevin.federation.postgres.jdbc :as jdbc :refer [ensure! fail!]]
   [datalevin.federation.postgres.joins :as joins]
   [datalevin.federation.postgres.mapping :as pm]
   [datalevin.federation.postgres.plan :as plan]
   [datalevin.federation.postgres.relational :as relational]
   [datalevin.federation.postgres.statistics :as statistics]
   [datalevin.federation.postgres.summary :as summary]
   [datalevin.query.source :as spi]
   [datalevin.query.source.value :as value])
  (:import
   [datalevin.utl QueryKey$KeySet]
   [java.sql Connection ResultSet SQLException]
   [java.util UUID]))

(def accept-mapping
  "Accept discovery metadata, a source UUID, relation/identity attribute IDs,
  and an attribute map. Values are column names or {:columns [...] :reference
  {:domain ... :type ...}}. Tables require a validated nondeferrable primary
  key;
  views require declared :key-columns, checked against each captured snapshot.
  This function performs no I/O."
  pm/accept)

(defn discover
  "Discover one [schema table] using :jdbc-url/:properties or :data-source.
  Returns portable catalog metadata, including unsupported physical types.
  Owns and closes its connection; never closes a caller-owned pool."
  [profile table]
  (let [context {:profile (jdbc/profile! profile) :cancelled (atom false)}]
    (with-open [conn (jdbc/connect! context)]
      (let [context (assoc context :connection conn)]
        (try (jdbc/begin! context)
             (jdbc/catalog! context table)
             (finally (.rollback ^Connection conn)))))))

(def ^:private common
  [:control :query-id :spi-version :features :authorization :consistency
   :limits])
(def ^:private request-constraints {:max-concurrent-requests 1 :rate-limit nil})
(def ^:private empty-charge (value/value-charge []))
(def ^:private connection-bytes
  ;; Heap held by an open connection and its session state: about 73 KB
  ;; measured for an idle pgjdbc connection in a repeatable-read
  ;; transaction, with margin. Result pages are charged per page.
  1048576)

(defn- active!
  [session]
  (jdbc/check! (:context session))
  (when (:closed? @(:state session)) (fail! :query-source/invalid :execution)))

(defn- close-portal!
  [context state]
  (when-let [portal (:portal @state)]
    (let [fetch (:fetch @state)]
      (swap! state dissoc :portal :fetch)
      (when fetch
        (try (.close ^java.sql.Statement fetch) (catch Exception _ nil))))
    ;; CLOSE and transaction rollback release backend resources even after
    ;; the read budget/deadline is exhausted. They do not retrieve provider
    ;; data.
    (try (with-open [stmt (jdbc/statement context (str "CLOSE " portal) [])]
           (.execute stmt))
         (catch Exception _ nil))))

(defn- reserve-cursor!
  [ctl accepted candidate bindings profile]
  (let [fixed (* 8 (value/value-charge [candidate bindings]))]
    (loop [n (if (= 1 (get-in candidate [:query :max-rows]))
               1
               (:fetch-size profile))]
      (let [bytes  (+ fixed
                      (if (:relational? candidate)
                        (+ 131072
                           (* n
                              (+ (* 16 (:max-row-bytes profile))
                                 (* 1024
                                    (get-in candidate
                                            [:query :physical-columns]))
                                 2048)))
                        (plan/fetch-charge accepted
                                           candidate
                                           n
                                           (:max-row-bytes profile))))
            result (try (spi/reserve! ctl {:retained-bytes bytes})
                        (catch clojure.lang.ExceptionInfo e
                          (if (and (> n 1)
                                   (= :query-source/limit (:error (ex-data e)))
                                   (= :retained-bytes (:category (ex-data e))))
                            nil
                            (throw e))))]
        ;; Failed reservations charge nothing. Reduce the page before any
        ;; SQL runs, retaining the same row cap and shared query memory
        ;; limit.
        (if result [result n] (recur (max 1 (quot n 2))))))))

(defn- next-row!
  [{:keys [accepted candidate inputs context state metrics decoder]}]
  (loop []
    (jdbc/check! context)
    (when (:closed? @state) (fail! :query-source/invalid :fetch))
    (let [inputs @inputs
          candidate @candidate
          {:keys [pending remaining portal more? input-index input-start
                  projection snapshot?]}
          @state]
      (cond
        pending pending
        (seq remaining)
        (let [[ordinal row] (first remaining)
              input         (when inputs (nth inputs (+ input-start ordinal)))
              bindings      (merge (:bindings candidate)
                                   (zipmap (map :variable (:requires candidate))
                                           (:values input)))]
          (when snapshot? (swap! metrics update :read-rows inc))
          (swap! state assoc :remaining (next remaining))
          (if-let [result
                   (if (:relational? candidate) row (@decoder bindings row))]
            (let [pending {:row result :id (:binding-id input)}]
              (swap! state assoc :pending pending)
              pending)
            (recur)))
        (and portal
             more?)
        (let [n     (get-in context [:profile :fetch-size])
              ;; One prepared FETCH serves every page of the portal.
              fetch #(or (:fetch @state)
                         (let [stmt (jdbc/statement context
                                                    (str "FETCH FORWARD " n
                                                         " FROM " portal)
                                                    [])]
                           (swap! state assoc :fetch stmt)
                           stmt))
              rows  (jdbc/query-statement!
                      context
                      :fetch
                      fetch
                      (fn [^ResultSet rs]
                        (if (:ordinal? candidate)
                          (let [decoded (@decoder rs)]
                            [(int (first decoded)) (vec (rest decoded))])
                          [(if inputs (.getInt rs 1) 0)
                           (if (:relational? candidate)
                             (@decoder rs)
                             (plan/read-row accepted
                                            projection
                                            rs
                                            (if inputs 1 0)))]))
                      n
                      ;; DECLARE opened the portal as a counted request.
                      {:continuation? true})]
          (swap! metrics update :read-rows + (count rows))
          (swap! state assoc :remaining (seq rows) :more? (= n (count rows)))
          (recur))
        portal (do (close-portal! context state) (recur))
        (< input-index (if inputs (count inputs) 1))
        (let [end           (if inputs
                              (min (count inputs)
                                   (+ input-index
                                      (:max-request-binding-rows
                                        plan/constraints)))
                              1)
              max-row-bytes (get-in context [:profile :max-row-bytes])
              query         (cond (:join? candidate)
                                  (joins/batch-query
                                    candidate
                                    (subvec inputs input-index end)
                                    max-row-bytes)
                                  (:relational? candidate) (:query candidate)
                                  inputs (plan/batch-sql
                                           accepted
                                           candidate
                                           (subvec inputs input-index end)
                                           max-row-bytes)
                                  :else (plan/sql accepted
                                                  candidate
                                                  (:bindings candidate)
                                                  max-row-bytes))]
          (if (and (:relational? candidate)
                   (nil? inputs)
                   (= 1 (:max-rows query)))
            ;; The compiler proves scalar aggregation returns at most one
            ;; row.
            ;; A normal SELECT with fetch size zero permits parallel
            ;; execution;
            ;; DECLARE/FETCH portals suppress it. Keep the same bounded
            ;; decoder.
            (let [rows (jdbc/query! context
                                    :fetch
                                    (:sql query)
                                    (:params query)
                                    (fn [^ResultSet rs] [0 (@decoder rs)])
                                    1
                                    0)]
              (swap! metrics update :read-rows + (count rows))
              (swap! state assoc
                :remaining (seq rows)
                :input-index end
                :input-start input-index))
            (let [portal (str "dtlv_"
                              (.replace (str (UUID/randomUUID)) "-" ""))]
              (jdbc/execute! context
                             :open
                             (str "DECLARE " portal
                                  " NO SCROLL CURSOR FOR " (:sql query))
                             (:params query))
              (swap! state assoc
                :portal portal
                :projection (select-keys query [:columns :presence-columns])
                :more? true
                :input-index end
                :input-start input-index)))
          (recur))
        :else nil))))

(defn- reserve-batch!
  [control minimum maximum]
  (loop [window maximum]
    (let [token (try
                  (spi/reserve! control
                                {:retained-bytes window :in-flight-batches 1})
                  (catch clojure.lang.ExceptionInfo e
                    (when-not (and (> window minimum)
                                   (= :query-source/limit (:error (ex-data e)))
                                   (= :retained-bytes (:category (ex-data e))))
                      (throw e))))]
      (if token [token window] (recur (max minimum (quot window 2)))))))

(defrecord Cursor [accepted candidate inputs context state metrics reservation
                   session-state decoder]
  spi/IQuerySourceCursor
  (-next-batch! [this {:keys [control max-rows max-bytes]}]
    (ensure! (and (identical? control (:control context))
                  (pos-int? max-rows)
                  (pos-int? max-bytes))
             :fetch)
    (let [started    (System/nanoTime)
          columns    (:columns @candidate)
          dependent? (boolean (seq (:requires @candidate)))
          charge     (fn [rows ids]
                       (if dependent?
                         (spi/batch-charge-bytes columns rows ids)
                         (spi/batch-charge-bytes columns rows)))]
      (locking state
        (try
          (jdbc/check! context)
          (let [first-row   (next-row! this)
                first-bytes (if first-row
                              (charge [(:row first-row)] [(:id first-row)])
                              (charge [] []))
                _           (when (> first-bytes max-bytes)
                              (fail! :query-source/limit :batch))
                [token window] (reserve-batch! control first-bytes max-bytes)]
            (try
              (loop [rows  []
                     ids   []
                     bytes (charge [] [])]
                (let [row       (when (< (count rows) max-rows)
                                  (next-row! this))
                      attempted (when row
                                  (if (empty? rows)
                                    (charge [(:row row)] [(:id row)])
                                    (+ bytes
                                       (- (value/value-charge [(:row row)])
                                          empty-charge)
                                       (if dependent?
                                         (- (value/value-charge [(:id row)])
                                            empty-charge)
                                         0))))]
                  (if (and row
                           (<= attempted window))
                    (do (swap! state dissoc :pending)
                        (recur (conj rows (value/owned-copy (:row row)))
                               (if dependent? (conj ids (:id row)) ids)
                               attempted))
                    (let [exhausted? (and (< (count rows) max-rows)
                                          (nil? row))]
                      (jdbc/check! context)
                      (swap! metrics #(-> %
                                          (update :batches inc)
                                          (update :rows + (count rows))
                                          (update :charged-bytes + bytes)))
                      (cond-> {:columns columns
                               :rows rows
                               :row-count (count rows)
                               :byte-count bytes
                               :reservation token
                               :exhausted? (boolean exhausted?)}
                        dependent? (assoc :binding-ids ids))))))
              (catch Throwable e (spi/release! token) (throw e))))
          (finally (swap! metrics update
                     :elapsed-ns
                     +
                     (- (System/nanoTime) started)))))))
  (-cursor-metrics [_] @metrics)
  (-close-cursor! [this]
    (locking state
      (when-not (:closed? @state)
        (close-portal! context state)
        (reset! inputs nil)
        (reset! candidate nil)
        (reset! decoder nil)
        (reset! state {:closed? true})
        (spi/release! reservation)
        (swap! session-state update :cursors disj this)))
    nil))

(defn- cursor!
  [session accepted candidate bindings capture]
  (let [{:keys [context state request]} session
        [token fetch-size] (reserve-cursor! (:control request)
                                            accepted
                                            candidate
                                            bindings
                                            (cond-> (:profile context)
                                              capture (assoc :fetch-size 1)))]
    (try
      (let [metrics (atom {:batches 0
                           :rows 0
                           :charged-bytes 0
                           :read-rows 0
                           :read-bytes nil
                           :external-requests 0
                           :elapsed-ns 0})
            owned-inputs (when bindings (value/owned-copy bindings))
            owned-candidate (value/owned-copy candidate)
            context (-> context
                        (assoc :metrics metrics)
                        (assoc-in [:profile :fetch-size] fetch-size))
            row-source
            (when capture
              (captured/row-source! context accepted capture owned-candidate))

            cursor
            (->Cursor
              accepted
              (atom owned-candidate)
              (atom owned-inputs)
              context
              (atom
                (if capture
                  {:snapshot? true
                   :input-start 0
                   :input-index (if owned-inputs (count owned-inputs) 1)
                   :remaining
                   (mapcat (fn [i]
                             (let [bindings
                                   (merge (:bindings owned-candidate)
                                          (zipmap
                                            (map :variable
                                                 (:requires owned-candidate))
                                            (:values (when owned-inputs
                                                       (nth owned-inputs i)))))]
                               (map #(vector i %) (row-source bindings))))
                     (range (if owned-inputs (count owned-inputs) 1)))}
                  {:input-index 0}))
              metrics
              token
              state
              (atom (if (:relational? owned-candidate)
                      (relational/row-reader (:query owned-candidate))
                      (plan/row-matcher accepted owned-candidate))))]
        (swap! state update :cursors conj cursor)
        cursor)
      (catch Throwable e (spi/release! token) (throw e)))))

(def ^:private temporal-codecs
  "Plan metadata must be immutable EDN, so bound and constant java.time
  values travel as ISO-8601 text and are parsed back before compilation."
  [[java.time.LocalDate :date #(java.time.LocalDate/parse %)]
   [java.time.LocalDateTime :date-time #(java.time.LocalDateTime/parse %)]
   [java.time.LocalTime :time #(java.time.LocalTime/parse %)]
   [java.time.OffsetTime :offset-time #(java.time.OffsetTime/parse %)]
   [java.time.OffsetDateTime
    :offset-date-time
    #(java.time.OffsetDateTime/parse %)]
   [java.time.Instant :instant #(java.time.Instant/parse %)]])

(defn- encode-temporal
  [x]
  (some (fn [[c kind]] (when (instance? c x) [kind (str x)])) temporal-codecs))

(defn- decode-temporal
  [[kind text]]
  (some (fn [[_ k parse]] (when (= k kind) (parse text))) temporal-codecs))

(defn- temporal-terms
  [clauses encode?]
  (letfn [(term [[tag x :as t]]
                (cond (and encode?
                           (= :const tag))
                      (if-let [encoded (encode-temporal x)]
                        [::temporal encoded]
                        t)
                      (and (not encode?)
                           (= ::temporal tag))
                      [:const (decode-temporal x)]
                      :else t))
          (clause [c]
                  (case (:kind c)
                    (:boolean :anti) (update c :clauses #(mapv clause %))
                    :predicate (update c :args #(mapv term %))
                    (:pattern :optional :absence)
                    (update c :terms #(mapv term %))
                    c))]
         (mapv clause clauses)))

(defn- portable-query
  [request fields]
  (let [q        (select-keys request fields)
        temporal (into {}
                       (keep (fn [[v x]]
                               (when-let [encoded (encode-temporal x)]
                                 [v encoded])))
                       (:bindings q))
        clauses  (temporal-terms (:clauses q) true)]
    (if (and (empty? temporal)
             (= clauses (:clauses q)))
      q
      (assoc q
             :clauses clauses
             :bindings (apply dissoc (:bindings q) (keys temporal))
             ::temporal-bindings temporal))))

(defn- compile-relational!
  [ctl views request max-row-bytes decline-on-limit?]
  (let [request (if-let [temporal (::temporal-bindings request)]
                  (-> request
                      (update :clauses temporal-terms false)
                      (update :bindings
                              merge
                              (update-vals temporal decode-temporal))
                      (dissoc ::temporal-bindings))
                  request)
        n       (count (filter #(#{:pattern :optional} (:kind %))
                               (:clauses request)))]
    (when (<= 1 n 32)
      (let [token
            (try (spi/reserve! ctl {:retained-bytes (+ 1048576 (* 32768 n n))})
                 (catch clojure.lang.ExceptionInfo e
                   (when-not (and decline-on-limit?
                                  (= :query-source/limit (:error (ex-data e)))
                                  (= :retained-bytes (:category (ex-data e))))
                     (throw e))))]
        (when token
          (try ((case (:mode request)
                  :relational-fragment relational/compile-fragment
                  :relational-window relational/compile-window
                  relational/compile-query)
                 views
                 request
                 max-row-bytes)
               (finally (spi/release! token))))))))

(defn- open-fragment!
  [session open]
  (let [{:keys [state request views context]} session]
    (locking state
      (active! session)
      (let [plan       (:plan open)
            sources    (:sources plan)
            query      (assoc (:query plan) :sources sources)
            inputs     (:inputs query)
            accepted   (into {}
                             (map (fn [{:keys [symbol definition-fingerprint]}]
                                    (let [view (views definition-fingerprint)]
                                      (ensure! view :open)
                                      [symbol (:accepted view)])))
                             sources)
            descriptor (get-in views
                               [(:definition-fingerprint open) :descriptor])]
        (ensure! (and (= (select-keys request common) (select-keys open common))
                      (= "relational-fragment" (:alternative-id open))
                      (empty? (:cursors @state))
                      (= :relational-fragment (:mode query))
                      descriptor
                      (= (:source-symbol open) (:symbol (first sources)))
                      (= (:definition-fingerprint open)
                         (:definition-fingerprint (first sources)))
                      (= (:scope-id open) (get-in descriptor [:scope :id]))
                      (= 0 (:region-id open))
                      (vector? inputs)
                      (seq inputs)
                      (vector? (:bindings open))
                      (<= 1
                          (count (:bindings open))
                          (min relational/max-input-bindings
                               (get-in request [:limits :binding-rows]))))
                 :open)
        (when (> (spi/binding-charge-bytes inputs (:bindings open))
                 (min relational/max-input-bytes
                      (get-in request [:limits :binding-bytes])))
          (fail! :query-source/limit :open))
        (let [compiled (compile-relational!
                         (:control request)
                         accepted
                         (assoc query :input-bindings (:bindings open))
                         (get-in context [:profile :max-row-bytes])
                         false)]
          (when-not compiled
            ;; The compiler refuses a statement past 65535 parameters. Report
            ;; key rows beyond the advertised per-statement maximum as a
            ;; limit, checked only on this failure path.
            (let [bindings (:bindings open)
                  one      (when (< 1 (count bindings))
                             (compile-relational!
                               (:control request)
                               accepted
                               (assoc query
                                      :input-bindings
                                      (subvec bindings 0 1))
                               (get-in context [:profile :max-row-bytes])
                               false))]
              (when (and one
                         (> (count bindings)
                            (relational/fragment-binding-rows one query)))
                (fail! :query-source/limit :open))))
          (ensure! (and compiled
                        (= (:columns open) (:columns compiled)))
                   :open)
          (cursor! session
                   (accepted (:symbol (first sources)))
                   {:relational? true
                    :query compiled
                    :columns (:columns compiled)
                    :requires []
                    :bindings {}}
                   nil
                   nil))))))

(declare request-cost)

(defn- session-relational-query
  [session open estimate?]
  (let [{:keys [views request context]} session
        plan       (:plan open)
        sources    (:sources plan)
        descriptor (get-in views [(:definition-fingerprint open) :descriptor])
        _          (ensure!
                     (and (= (select-keys request common)
                             (select-keys open common))
                          (seq sources)
                          descriptor
                          (= 0 (:region-id open))
                          (= (:source-symbol open) (:symbol (first sources)))
                          (= (:definition-fingerprint open)
                             (:definition-fingerprint (first sources)))
                          (= (:scope-id open) (get-in descriptor [:scope :id])))
                     :open)
        accepted   (into {}
                         (map (fn [{:keys [symbol definition-fingerprint]}]
                                (let [view (views definition-fingerprint)]
                                  (ensure! view :open)
                                  [symbol (:accepted view)])))
                         sources)
        query      (assoc (:query plan)
                          :sources sources
                          ::relational/estimate? estimate?
                          ::relational/binary-associations
                          (into #{}
                                (keep (fn [view]
                                        (when @(:binary-association? view)
                                          (get-in view
                                                  [:accepted :requirements
                                                   :table]))))
                                (vals views)))
        compiled   (compile-relational! (:control request)
                                        accepted
                                        query
                                        (get-in context
                                                [:profile :max-row-bytes])
                                        false)]
    (ensure! (and compiled
                  (= (:columns open) (:columns compiled)))
             :open)
    [compiled (accepted (:symbol (first sources)))]))

(defrecord Session [views request context info state reservations registration
                    stats]
  spi/IQuerySourceSession
  (-session-info [_] info)
  (-open-cursor [this open]
    (locking state
      (active! this)
      (let [candidate  (get-in @state [:plans (:plan open)])
            view       (get views (:definition-fingerprint open))
            dependent? (boolean (seq (:requires candidate)))]
        (when-not view (fail! :query-source/stale-definition :open))
        (ensure!
          (and candidate
               (= (:definition-fingerprint candidate)
                  (:definition-fingerprint open))
               (= (:id candidate) (:alternative-id open))
               (= (select-keys candidate [:source-symbol :region-id :scope-id])
                  (select-keys open [:source-symbol :region-id :scope-id]))
               (= (select-keys request common) (select-keys open common))
               (empty? (:cursors @state)))
          :open)
        (if dependent?
          (do (ensure! (and (vector? (:bindings open))
                            (<= 1
                                (count (:bindings open))
                                (min (:max-binding-rows plan/constraints)
                                     (get-in request [:limits :binding-rows]))))
                       :open)
              (when (> (spi/binding-charge-bytes (:requires candidate)
                                                 (:bindings open))
                       (min (:max-binding-bytes plan/constraints)
                            (get-in request [:limits :binding-bytes])))
                (fail! :query-source/limit :open)))
          (ensure! (not (contains? open :bindings)) :open))
        (cursor! this
                 (:accepted view)
                 candidate
                 (when dependent? (:bindings open))
                 (when (and (not (:join? candidate))
                            (:snapshot view))
                   view)))))
  (-cancel-session! [_ _]
    (reset! (:cancelled context) true)
    (jdbc/abort! (:connection context))
    nil)
  (-close-session! [_]
    (locking state
      (let [[before _] (swap-vals! state assoc :closed? true)]
        (when-not (:closed? before)
          (run! spi/-close-cursor! (:cursors before))
          (spi/unregister-cancel! registration)
          (try (.rollback ^Connection (:connection context))
               (catch Exception _ nil))
          (jdbc/close! (:connection context))
          (jdbc/close! (:limiter context))
          (doseq [view (vals views)]
            (reset! (:statistics view) nil)
            (when-let [snapshot (:snapshot view)]
              (captured/close! (:indexes view))
              (reset! snapshot nil)))
          (run! spi/release! @reservations)
          (reset! reservations [])
          (reset! state {:closed? true})
          (swap! stats update :live-sessions dec))))
    nil)

  spi/IRelationalQuerySession
  (-open-relational-cursor [this open]
    (locking state
      (active! this)
      (ensure! (and (= (select-keys request common) (select-keys open common))
                    (empty? (:cursors @state))
                    (= "relational" (:alternative-id open))
                    (not (contains? open :bindings)))
               :open)
      (let [[compiled accepted] (session-relational-query this open false)]
        (cursor! this
                 accepted
                 {:relational? true
                  :query compiled
                  :columns (:columns compiled)
                  :requires []
                  :bindings {}}
                 nil
                 nil))))

  spi/IRelationalEstimateSession
  (-estimate-relational [this open]
    (locking state
      (active! this)
      (when (and (get-in context [:profile :statistics?])
                 (empty? (:cursors @state)))
        (let [[compiled _] (session-relational-query this open true)
              latency      (request-cost this)]
          (when (and latency
                     (<= 1 (:fetch-size (:profile context))))
            (when-let [size (jdbc/explain-size! context
                                                (or (:size-query compiled)
                                                    compiled)
                                                (:receiver-work? open))]
              (assoc size
                     :request-ns latency
                     :fetch-rows (get-in context [:profile :fetch-size]))))))))

  spi/IRelationalFanoutSession
  (-sample-relational [this open]
    (locking state
      (active! this)
      (when (and (get-in context [:profile :statistics?])
                 (empty? (:cursors @state)))
        (let [start        (System/nanoTime)
              [compiled _] (session-relational-query this open :sample)
              remaining    (- (:budget-ms open)
                              (quot (- (System/nanoTime) start) 1000000))]
          (when-let [query (:fanout-query compiled)]
            (jdbc/sample-fanout! context query remaining))))))

  spi/IRelationalFragmentSession
  (-open-relational-fragment-cursor [this open] (open-fragment! this open))

  spi/IQuerySourceTextExtrema
  (-text-extremum [this open]
    (locking state
      (active! this)
      (ensure! (= (select-keys request common) (select-keys open common))
               :fetch)
      (let [view       (views (:definition-fingerprint open))
            accepted   (:accepted view)
            descriptor (:descriptor view)
            columns    (when accepted
                         (pm/attribute-columns accepted (:attribute open)))
            column     (first columns)
            physical   (get-in accepted [:requirements :columns column])
            values     (:values open)
            operator   (:operator open)]
        (ensure! (and view
                      (= descriptor (:source-descriptor open))
                      (= (:scope-id open) (get-in descriptor [:scope :id]))
                      (#{:min :max} operator)
                      (= 1 (count columns))
                      (#{"text" "varchar"} (pm/storage-type physical))
                      (vector? values)
                      (<= 1 (count values) 256)
                      (every? string? values))
                 :fetch)
        (let [token (spi/reserve! (:control request)
                                  {:retained-bytes
                                   (+ 8192 (* 4 (value/value-charge values)))})]
          (try
            (ensure! (every? #(and (not (str/includes? % "\u0000"))
                                   (.canEncode
                                     (.newEncoder
                                       java.nio.charset.StandardCharsets/UTF_8)
                                     ^String %))
                             values)
                     :fetch)
            (let
              [;; A zero-row reference inherits the accepted column's exact
               ;; collation, including nondefault and schema-qualified
               ;; ones.
               native (str "COALESCE(b.v,(SELECT r."
                           (jdbc/identifier column)
                           " FROM ONLY "
                           (jdbc/relation (get-in accepted
                                                  [:requirements :table]))
                           " AS r WHERE FALSE))")
               sql
               (str
                 (str "SELECT (SELECT collisdeterministic FROM "
                      "pg_catalog.pg_collation WHERE oid=?::oid), ")
                 (name operator)
                 "("
                 native
                 ") FROM (VALUES "
                 (str/join "," (repeat (count values) "(?::text)"))
                 ") AS b(v)")

               [deterministic result]
               (first (jdbc/query! context
                                   :fetch
                                   sql
                                   (into [(:collation physical)] values)
                                   (fn [^ResultSet rs] [(.getBoolean rs 1)
                                                        (.getString rs 2)])))]
              (when-not deterministic (fail! :query-source/unsupported :fetch))
              (ensure! (and result
                            (some #(= result %) values))
                       :fetch)
              result)
            (finally (spi/release! token))))))))

(defn- descriptor
  [accepted profile compiled]
  (cond-> (assoc (mapping/compiled-source-info compiled
                                               (:compute-context-id profile))
                 :read-capabilities #{:snapshot}
                 :datalevin.query.source/native-extrema-relational? true
                 :datalevin.query.source/absence-relational? true
                 :datalevin.query.source/anti-join-relational? true
                 :datalevin.query.source/anti-values-relational? true
                 :datalevin.query.source/values-relational? true
                 :datalevin.query.source/boolean-filters-relational? true
                 :datalevin.query.source/independent-rows-upper-bound? true
                 :datalevin.query.source/nullable-projections-relational? true
                 ::accepted accepted)
    (and (:relational? profile)
         (not= :dependent (:whole-query-mode profile))
         (not (pm/spooled? accepted)))
    (assoc :datalevin.query.source/integer-domain-limit 8192
           :datalevin.query.source/integer-reference-key? true)
    (:predicate-prefilters? profile)
    (assoc :datalevin.query.source/predicate-prefilters #{:like-any})))

(defn- capture!
  "Capture one bounded owned relation before publishing a replayable session."
  [context accepted reservations]
  (let [query         (plan/snapshot-sql accepted
                                         (get-in context
                                                 [:profile :max-row-bytes]))
        [workspace n] (reserve-cursor! (:control context)
                                       accepted
                                       {:snapshot? true}
                                       nil
                                       (:profile context))
        portal        (str "dtlv_" (.replace (str (UUID/randomUUID)) "-" ""))
        state         (atom {})
        seen          (QueryKey$KeySet.)]
    (try (jdbc/execute! context
                        :acquisition
                        (str "DECLARE " portal
                             " NO SCROLL CURSOR FOR " (:sql query))
                        [])
         (reset! state {:portal portal})
         (loop [out []]
           (let [rows (jdbc/query! context
                                   :acquisition
                                   (str "FETCH FORWARD " n " FROM " portal)
                                   []
                                   #(plan/read-row accepted query %)
                                   n
                                   nil
                                   ;; DECLARE was the counted request.
                                   {:continuation? true})
                 out  (reduce (fn [out row]
                                (jdbc/check! context)
                                (let [key (mapv row (pm/key-columns accepted))]
                                  (when-not (every? some? key)
                                    (fail! :query-source/invalid :identity))
                                  ;; Reserve both retained rows and
                                  ;; duplicate-key tracking before
                                  ;; ownership.
                                  (let [token (spi/reserve!
                                                (:control context)
                                                {:retained-bytes
                                                 (+ 512
                                                    (* 4
                                                       (value/value-charge
                                                         [row key])))})]
                                    (swap! reservations conj token)
                                    (when-not (.add seen key)
                                      (fail! :query-source/invalid :identity))
                                    (conj out (value/owned-copy row)))))
                              out
                              rows)]
             (if (= n (count rows)) (recur out) out)))
         (finally (close-portal! context state) (spi/release! workspace)))))

(defn- verify-acquisition!
  [context views oids before columns]
  (let [relations
        (or (:relations columns)
            (into []
                  (comp (filter #(get-in % [:accepted :requirements :security]))
                        (map :accepted))
                  (vals views)))]
    (when (or (seq relations) (pos? (or (:count before) 0)))
      (let [verify!
            (fn [context]
              ;; Role attributes and memberships can change without a
              ;; relation lock or a referenced function changing. Recheck
              ;; every accepted security scope after data capture.
              (doseq [accepted relations]
                (pm/verify! accepted
                            (jdbc/catalog! context
                                           (get-in accepted
                                                   [:requirements :table]))))
              (when columns
                (when-not (= (:fingerprint columns)
                             (jdbc/column-snapshot! context
                                                    (:relations columns)))
                  (fail! :query-source/snapshot-lost :acquisition)))
              (when (pos? (or (:count before) 0))
                (when-not (= before (jdbc/function-snapshot! context oids))
                  (fail! :query-source/stale-definition :acquisition))))]
        (if (every? :snapshot (vals views))
          ;; All data is now owned locally. Reuse this connection
          ;; (including a single-connection pool) for the fresh metadata
          ;; checks.
          (do (jdbc/restart! context) (verify! context))
          ;; Ordinary SQL cursors still need the original data snapshot.
          ;; Keep it pinned while a temporary, equally authorized
          ;; connection checks versions.
          (let [ctl          (:control context)
                token        (spi/reserve! ctl {:retained-bytes connection-bytes})
                connection   (atom nil)
                registration (volatile! nil)]
            (try
              (vreset!
                registration
                (spi/register-cancel! ctl (fn [_] (jdbc/abort! @connection))))
              (let [conn    (jdbc/request! context
                                           :acquisition
                                           #(let [conn (jdbc/connect! context)]
                                              (reset! connection conn)
                                              conn))
                    context (assoc context :connection conn)]
                (jdbc/begin! context)
                (verify! context))
              (finally (when-let [r @registration] (spi/unregister-cancel! r))
                       (when-let [conn @connection]
                         (try (.rollback ^Connection conn)
                              (catch Exception _ nil))
                         (jdbc/close! conn))
                       (spi/release! token)))))))))

(defn- acquire
  [source request]
  (let [{:keys [profile stats]} source
        ctl          (:control request)
        cancelled    (atom false)
        connection   (atom nil)
        registration (spi/register-cancel! ctl
                                           (fn [_]
                                             (reset! cancelled true)
                                             (jdbc/abort! @connection)))
        reservations (atom [])
        limiter      (atom nil)
        admission    (atom nil)]
    (try
      (spi/check-active! ctl)
      (ensure! (and (= 2 (:spi-version request))
                    (= #{} (:features request))
                    (seq (:source-descriptors request)))
               :acquisition)
      (swap! reservations conj
        (spi/reserve!
          ctl
          {:retained-bytes
           (+ connection-bytes
              (* 4 (value/value-charge (:source-descriptors request))))}))
      (reset! limiter (spi/request-limiter ctl request-constraints))
      (let [views    (into
                       {}
                       (map
                         (fn [d]
                           (let [accepted (::accepted d)
                                 compiled (pm/compiled! accepted)]
                             (ensure!
                               (and (= d (descriptor accepted profile compiled))
                                    (= (:source-instance-id d)
                                       (get-in source
                                               [:descriptor
                                                :source-instance-id])))
                               :acquisition)
                             [(:definition-fingerprint d)
                              (cond-> {:descriptor d
                                       :accepted accepted
                                       :statistics (atom nil)
                                       :binary-association? (atom false)}
                                (pm/spooled? accepted)
                                (assoc :snapshot (atom nil)
                                       :indexes (atom {})))])))
                       (:source-descriptors request))
            context  {:profile profile
                      :control ctl
                      :cancelled cancelled
                      :limiter @limiter
                      :metrics stats
                      :request-observation (atom {:count 0 :elapsed-ns 0})}
            checkout (assoc context
                            :checkout-deadline
                            (jdbc/checkout-deadline context))
            _        (reset! admission (jdbc/admit-acquisition! checkout))
            conn     (jdbc/request! context
                                    :acquisition
                                    #(let [conn (jdbc/connect! checkout)]
                                       (reset! connection conn)
                                       conn))
            context  (assoc context :connection conn)]
        (jdbc/check! context)
        (jdbc/begin! context)
        ;; LOCK is snapshot-free, but a materialized-view SELECT is not.
        ;; Finish all ordinary locks before any SELECT can freeze the
        ;; transaction view. Column grants do not authorize LOCK TABLE.
        ;; Recover its permission error in a savepoint and use zero-row
        ;; mapped reads for that group.
        (let [ordered (sort-by #(pr-str
                                  (get-in % [:accepted :requirements :table]))
                               (vals views))
              narrow? (not (jdbc/try-lock!
                             context
                             (into []
                                   (comp
                                     (map #(get-in % [:accepted :requirements]))
                                     (remove #(= "m" (:kind %))))
                                   ordered)))]
          (doseq [view  ordered
                  :let  [requirements (get-in view [:accepted :requirements])
                         kind         (:kind requirements)]
                  :when (or narrow? (#{"v" "m"} kind))]
            ;; SELECT checks only these mapped/key columns, including for
            ;; views whose underlying relations have narrower invoker
            ;; grants.
            (jdbc/query! context
                         :acquisition
                         (str "SELECT "
                              (if narrow?
                                (str/join ","
                                          (map jdbc/identifier
                                               (keys (:columns requirements))))
                                "1")
                              " FROM "
                              (when (and narrow?
                                         (= "r" kind))
                                "ONLY ")
                              (jdbc/relation (:table requirements))
                              " LIMIT 0")
                         []
                         (constantly nil)))
          (doseq [{:keys [accepted statistics binary-association?]} (vals
                                                                      views)]
            (let [columns (when (and (:statistics? profile)
                                     (not (false?
                                            (:datalevin.query.source/estimates?
                                              request)))
                                     (not (pm/spooled? accepted)))
                            (vec (keys (get-in accepted
                                               [:requirements :columns]))))
                  _       (when columns
                            (swap! reservations conj
                              (spi/reserve! ctl
                                            {:retained-bytes
                                             (+ 1024
                                                (* 512 (count columns)))})))
                  catalog (jdbc/catalog! context
                                         (get-in accepted
                                                 [:requirements :table])
                                         columns)]
              (pm/verify! accepted catalog)
              ;; Reuse the complete acquisition catalog; no additional
              ;; request or persistent mapping field is needed for physical
              ;; arity.
              (reset! binary-association? (summary/binary-association? catalog))
              (when columns (reset! statistics (:statistics catalog)))))
          (when (or narrow?
                    (some #(#{"v" "m"}
                             (get-in % [:accepted :requirements :kind]))
                          (vals views)))
            (jdbc/verify-snapshot!
              context
              (mapv #(get-in % [:accepted :requirements :oid]) (vals views))
              narrow?))
          (let [columns       (when narrow?
                                (let [relations (mapv :accepted ordered)]
                                  {:relations relations
                                   :fingerprint
                                   (jdbc/column-snapshot! context relations)}))
                function-oids (into
                                []
                                (keep
                                  #(when (get-in %
                                                 [:accepted :requirements
                                                  :security])
                                     (get-in % [:accepted :requirements :oid])))
                                (vals views))
                functions     (when (seq function-oids)
                                (jdbc/function-snapshot! context
                                                         function-oids))]
            (doseq [view (vals views)]
              (when-let [snapshot (:snapshot view)]
                (reset! snapshot (capture! context
                                           (:accepted view)
                                           reservations))))
            ;; Data-transaction catalogs can hide concurrent role/function
            ;; changes that affected execution. Validate security scopes
            ;; and fresh function versions after all captures, before
            ;; publication.
            (verify-acquisition! context
                                 views
                                 function-oids
                                 functions
                                 columns)))
        (let [session (->Session
                        views
                        request
                        context
                        (merge (select-keys (:descriptor source)
                                            [:source-instance-id
                                             :compute-context-id])
                               {:spi-version 2
                                :features #{}
                                :consistency :snapshot
                                :session-id (UUID/randomUUID)
                                :authorization-token :postgres-profile
                                :acquired-at-ms (System/currentTimeMillis)
                                :data-version nil
                                :consumption {:opens :many :max-open-cursors 1}
                                :request-constraints request-constraints})
                        (atom {:plans {} :cursors #{}})
                        reservations
                        registration
                        stats)]
          (swap! stats update :live-sessions inc)
          session))
      (catch Throwable e
        (spi/unregister-cancel! registration)
        (jdbc/close! @connection)
        (jdbc/close! @limiter)
        (run! spi/release! @reservations)
        (if (instance? SQLException e)
          (jdbc/translate! {:control ctl :cancelled cancelled} :acquisition e)
          (throw e)))
      (finally (jdbc/close! @admission)))))

(defn- plan-request!
  [descriptor session request]
  (active! session)
  (ensure! (and (= descriptor (:source-descriptor request))
                (= descriptor
                   (get-in session
                           [:views (:definition-fingerprint descriptor)
                            :descriptor]))
                (= (select-keys request common)
                   (select-keys (:request session) common))
                (= (:scope-id request) (get-in descriptor [:scope :id])))
           :planning))

(defn- access-candidates
  [descriptor accepted profile request]
  (mapv (fn [candidate]
          (plan/project
            (merge candidate
                   (select-keys request
                                [:source-symbol :region-id :scope-id :bindings])
                   {:predicates (if (pm/spooled? accepted)
                                  []
                                  (plan/predicates accepted candidate request))
                    :definition-fingerprint (:definition-fingerprint
                                              descriptor)})
            request))
        (plan/choices descriptor request (:fusion? profile))))

(defn- estimate-request
  [request]
  (select-keys request
               [:source-symbol :region-id :scope-id :clauses :bindings
                :max-alternatives
                :available-inputs :required-vars :demand]))

(defn- estimate-reservation
  [ctl bytes]
  (try (spi/reserve! ctl {:retained-bytes bytes})
       (catch clojure.lang.ExceptionInfo e
         (when-not (and (= :query-source/limit (:error (ex-data e)))
                        (= :retained-bytes (:category (ex-data e))))
           (throw e)))))

(defn- prepared-access!
  [descriptor accepted profile session request]
  ;; One session-owned preparation feeds the estimate quote, optional
  ;; probes, and the final opaque plan handles. It never crosses
  ;; query/session bounds.
  (let [key   (assoc (estimate-request request)
                     :definition-fingerprint
                     (:definition-fingerprint descriptor))
        slot  [(:source-symbol request) (:region-id request)]
        state (:state session)]
    (or
      (let [prepared (get-in @state [:prepared-access slot])]
        (when (= key (:request prepared)) prepared))
      (when-let [scratch (estimate-reservation (:control request)
                                               (+ 1048576
                                                  (*'
                                                    8
                                                    (:max-alternatives request)
                                                    (value/value-charge key))))]
        (try
          (let [candidates (access-candidates descriptor
                                              accepted
                                              profile
                                              request)
                queries    (if (and (:statistics? profile)
                                    (:filtered-statistics? profile)
                                    (not (pm/spooled? accepted)))
                             (into []
                                   (keep (fn [candidate]
                                           (when-let [query (plan/estimate-sql
                                                              accepted
                                                              candidate)]
                                             [(:id candidate) query])))
                                   candidates)
                             [])
                data       {:request key
                            :candidates candidates
                            :queries queries}]
            (when-let [token (estimate-reservation
                               (:control request)
                               (+ 1024 (* 4 (value/value-charge data))))]
              (swap! (:reservations session) conj token)
              (let [owned (value/owned-copy data)]
                (when-let [previous
                           (get-in @state [:prepared-access slot :reservation])]
                  (spi/release! previous))
                (swap! state assoc-in
                  [:prepared-access slot]
                  (assoc owned :reservation token))
                owned)))
          (finally (spi/release! scratch)))))))

(defn- request-cost
  [session]
  (let [{:keys [count elapsed-ns]} @(get-in session
                                            [:context :request-observation])]
    (when (pos? count)
      (max 1 (long (Math/ceil (/ (double elapsed-ns) count)))))))

(defn- estimation-info
  [descriptor accepted profile session request]
  (when-let [prepared
             (prepared-access! descriptor accepted profile session request)]
    (let [observed   (statistics/reference-statistics
                       accepted
                       @(get-in session
                                [:views (:definition-fingerprint descriptor)
                                 :statistics])
                       (vals (:views session)))
          candidates (:candidates prepared)
          rows       (keep #(when (empty? (:requires %))
                              (:rows (statistics/estimate accepted % observed)))
                           candidates)
          n          (count (distinct (map second (:queries prepared))))
          cost       (request-cost session)]
      {:rows (when (seq rows) (reduce min rows))
       :relation-rows (:rows observed)
       :batch-rows (:fetch-size profile)
       :request-ns cost
       :probe-requests n
       :estimated-ns (when cost (*' 2 cost n))})))

(defn- prepare-estimates!
  [descriptor accepted profile session request budget]
  (when (and (:statistics? profile)
             (:filtered-statistics? profile)
             (not (pm/spooled? accepted))
             (some #(= :predicate (:kind %)) (:clauses request)))
    (let [key   (estimate-request request)
          slot  [(:source-symbol request) (:region-id request)]
          state (:state session)
          ctl   (:control request)]
      (when-not (= key (get-in @state [:estimates slot :request]))
        ;; Admit candidate/SQL construction and bounded JSON decoding
        ;; before I/O. Optional estimation can decline scratch, leaving
        ;; ordinary planning intact.
        (when-let [scratch (estimate-reservation
                             ctl
                             (+ 1048576
                                (*' 8
                                    (:max-alternatives request)
                                    (value/value-charge key))))]
          (try
            (let [started  (System/nanoTime)
                  queries  (:queries (prepared-access! descriptor
                                                       accepted
                                                       profile
                                                       session
                                                       request))
                  rows     (loop [pending (seq (distinct (map second queries)))
                                  n       0
                                  rows    {}]
                             (if (and pending
                                      (< n (:max-requests budget))
                                      (<= (+ (- (System/nanoTime) started)
                                             (*' 2
                                                 (or (request-cost session)
                                                     Long/MAX_VALUE)))
                                          (:max-elapsed-ns budget)))
                               (let [query    (first pending)
                                     estimate (jdbc/explain-rows! (:context
                                                                    session)
                                                                  query)]
                                 (recur (next pending)
                                        (inc n)
                                        (cond-> rows
                                          (some? estimate) (assoc query
                                                                  estimate))))
                               rows))
                  observed (System/currentTimeMillis)
                  counts   (into {}
                                 (keep (fn [[id query]]
                                         (when-some [n (get rows query)]
                                           [id
                                            {:rows n
                                             :observed-at-ms observed}])))
                                 queries)]
              (when (seq counts)
                (let [data {:request key :counts counts}]
                  (when-let [token (estimate-reservation
                                     ctl
                                     (+ 1024 (* 4 (value/value-charge data))))]
                    (swap! (:reservations session) conj token)
                    (swap! state assoc-in
                      [:estimates slot]
                      (value/owned-copy data))))))
            (finally (spi/release! scratch))))))))

(defrecord PostgresSource [descriptor accepted profile stats]
  spi/IQuerySourceJoinPlanning
  (-plan-joins [_ session request]
    (locking (:state session)
      (plan-request! descriptor session request)
      {:alternatives
       (if-not (:relational? profile)
         []
         (let [ctl     (:control request)
               sources (:datalevin.query.source/region-sources request)
               views   (into {}
                             (map (fn [{:keys [symbol descriptor]}]
                                    (let [view (get-in session
                                                       [:views
                                                        (:definition-fingerprint
                                                          descriptor)])]
                                      (ensure! (= descriptor (:descriptor view))
                                               :planning)
                                      [symbol view])))
                             sources)
               scratch (estimate-reservation ctl
                                             (+ 1048576
                                                (* 32768
                                                   (count (:clauses request))
                                                   (count (:clauses
                                                            request)))))]
           (if-not scratch
             []
             (try
               (mapv
                 (fn [candidate]
                   (let [token (spi/reserve!
                                 ctl
                                 {:retained-bytes
                                  (+ 4096
                                     (* 4 (value/value-charge candidate)))})]
                     (try (let [handle (Object.)]
                            (swap! (:state session) assoc-in
                              [:plans handle]
                              (value/owned-copy candidate))
                            (swap! (:reservations session) conj token)
                            {:id (:id candidate)
                             :plan handle
                             :covers (set (map :id (:clauses candidate)))
                             :prefilters (set (map :id (:predicates candidate)))
                             :requires (:requires candidate)
                             :columns (:columns candidate)
                             :scope-id (:scope-id request)
                             :completion :all-bindings
                             :access {:kind :join
                                      :anchor-clause (get-in candidate
                                                             [:anchor :id])}
                             :properties {:replay :identical
                                          :ordering []
                                          :blocking-state :none}
                             :constraints plan/constraints
                             :estimate (statistics/with-request-cost
                                         (:estimate candidate)
                                         true
                                         (request-cost session)
                                         (:fetch-size profile))
                             :explain
                             {:label (if (get-in candidate
                                                 [:query :protected-prefix?])
                                       "PostgreSQL protected-prefix join"
                                       "PostgreSQL filtered dependent join")}})
                          (catch Throwable e (spi/release! token) (throw e)))))
                 (joins/alternatives
                   views
                   (assoc request :bound-join-mode (:bound-join-mode profile))
                   (:max-row-bytes profile)))
               (finally (spi/release! scratch))))))}))

  spi/IQuerySourceEstimation
  (-estimation-info [_ session request]
    (locking (:state session)
      (plan-request! descriptor session request)
      (estimation-info descriptor accepted profile session request)))
  (-prepare-estimates [_ session request budget]
    (locking (:state session)
      (plan-request! descriptor session request)
      (ensure! (empty? (:cursors @(:state session))) :acquisition)
      (prepare-estimates! descriptor accepted profile session request budget))
    nil)

  spi/IRelationalWindowSource
  (-plan-relational-window [_ request]
    (when (and (:relational? profile)
               (not= :dependent (:whole-query-mode profile))
               (= :relational-window (:mode request)))
      (let [sources (:sources request)
            views   (into {}
                          (map (fn [{:keys [symbol descriptor]}]
                                 [symbol (::accepted descriptor)]))
                          sources)]
        (when (and (= descriptor (:descriptor (first sources)))
                   (every? some? (vals views))
                   (compile-relational! (:control request)
                                        views
                                        request
                                        (:max-row-bytes profile)
                                        true))
          {:columns (:columns request)
           :plan {:sources (mapv (fn [{:keys [symbol descriptor]}]
                                   {:symbol symbol
                                    :definition-fingerprint
                                    (:definition-fingerprint descriptor)})
                                 sources)
                  :query (portable-query
                           request
                           [:mode :semantics-version :clauses :bindings :find
                            :with :columns :window
                            :datalevin.query.source/ignore-nil-extrema])}}))))

  spi/IRelationalQuerySource
  (-plan-relational [_ request]
    (when (and (:relational? profile)
               (not= :dependent (:whole-query-mode profile)))
      (let [sources (:sources request)
            views   (into {}
                          (map (fn [{:keys [symbol descriptor]}]
                                 [symbol (::accepted descriptor)]))
                          sources)]
        (when (and (= descriptor (:descriptor (first sources)))
                   (every? some? (vals views))
                   (or (= :sql (:whole-query-mode profile))
                       (nil? (plan/dependent-preference views request)))
                   (compile-relational! (:control request)
                                        views
                                        request
                                        (:max-row-bytes profile)
                                        true))
          {:columns (:columns request)
           :plan {:sources (mapv (fn [{:keys [symbol descriptor]}]
                                   {:symbol symbol
                                    :definition-fingerprint
                                    (:definition-fingerprint descriptor)})
                                 sources)
                  :query (portable-query
                           request
                           [:mode :semantics-version :clauses :bindings :find
                            :with :columns :datalevin.query.source/existence-key
                            :datalevin.query.source/integer-reference-key
                            :datalevin.query.source/fanout-key
                            :datalevin.query.source/decimal-expressions
                            :datalevin.query.source/native-extrema
                            :datalevin.query.source/ignore-nil-extrema])}}))))

  spi/IRelationalFragmentSource
  (-plan-relational-fragment [_ request]
    (when (and (:relational? profile)
               (= :relational-fragment (:mode request))
               (seq (:inputs request)))
      (let [sources (:sources request)
            views   (into {}
                          (map (fn [{:keys [symbol descriptor]}]
                                 [symbol (::accepted descriptor)]))
                          sources)]
        (when-let [compiled (and (= descriptor (:descriptor (first sources)))
                                 (every? some? (vals views))
                                 (compile-relational! (:control request)
                                                      views
                                                      request
                                                      (:max-row-bytes profile)
                                                      true))]
          (let [independent-rows
                (when (and
                        (:datalevin.query.source/independent-rows-upper-bound?
                          request)
                        (:fusion? profile)
                        (= 1 (count sources))
                        (not (pm/spooled? accepted))
                        (every? #(= :variable (:kind %)) (:find request)))
                  (plan/independent-rows-upper-bound accepted
                                                     (:clauses request)
                                                     (:bindings request)))]
            (cond->
              {:columns (:columns request)
               :constraints {:max-binding-rows
                             (relational/fragment-binding-rows compiled request)

                             :max-binding-bytes relational/max-input-bytes}
               :plan {:sources (mapv (fn [{:keys [symbol descriptor]}]
                                       {:symbol symbol
                                        :definition-fingerprint
                                        (:definition-fingerprint descriptor)})
                                     sources)
                      :query (portable-query
                               request
                               [:mode :semantics-version :clauses :bindings
                                :find :with :columns :inputs
                                :datalevin.query.source/ignore-nil-extrema])}}
              (some? independent-rows)
              (assoc :datalevin.query.source/independent-rows-upper-bound
                     independent-rows)))))))

  spi/IQuerySource
  (-source-info [_] descriptor)
  (-open-session [this request] (acquire this request))
  (-plan-source [_ session request]
    (let [state (:state session)
          ctl   (:control request)]
      (locking state
        (plan-request! descriptor session request)
        (let [access     (get-in @state
                                 [:prepared-access
                                  [(:source-symbol request)
                                   (:region-id request)]])
              candidates (if (= (assoc (estimate-request request)
                                       :definition-fingerprint
                                       (:definition-fingerprint descriptor))
                                (:request access))
                           (:candidates access)
                           (access-candidates descriptor
                                              accepted
                                              profile
                                              request))
              observed   (statistics/reference-statistics
                           accepted
                           @(get-in session
                                    [:views (:definition-fingerprint descriptor)
                                     :statistics])
                           (vals (:views session)))
              prepared   (get-in @state
                                 [:estimates
                                  [(:source-symbol request)
                                   (:region-id request)]])
              filtered   (when (= (estimate-request request)
                                  (:request prepared))
                           (:counts prepared))
              selective  (statistics/filtered-selectivities candidates
                                                            observed
                                                            filtered)]
          {:alternatives
           (mapv
             (fn [{:keys [id anchor columns requires kind] :as candidate}]
               (let [predicates (:predicates candidate)
                     token      (spi/reserve!
                                  ctl
                                  {:retained-bytes
                                   (+ 4096
                                      (* 4 (value/value-charge candidate)))})]
                 (try (let [handle (Object.)]
                        (swap! state assoc-in
                          [:plans handle]
                          (if (identical? candidates (:candidates access))
                            candidate
                            (value/owned-copy candidate)))
                        (swap! (:reservations session) conj token)
                        {:id id
                         :plan handle
                         :covers (set (map :id (:clauses candidate)))
                         :prefilters (set (map :id predicates))
                         :requires requires
                         :columns columns
                         :scope-id (:scope-id request)
                         :completion :all-bindings
                         :access {:kind kind :anchor-clause (:id anchor)}
                         :properties
                         {:replay :identical :ordering [] :blocking-state :none}

                         :constraints plan/constraints
                         :estimate (statistics/with-scan-cost
                                     (statistics/with-request-cost
                                       (statistics/estimate accepted
                                                            candidate
                                                            observed
                                                            (get filtered id)
                                                            selective)
                                       (boolean (seq requires))
                                       (request-cost session)
                                       (:fetch-size profile))
                                     accepted candidate observed selective)
                         :explain {:label "PostgreSQL table access"}})
                      (catch Throwable e (spi/release! token) (throw e)))))
             candidates)})))))

(defn source
  "Reopen accepted metadata without I/O. Runtime profiles require a public
  :compute-context-id and either :jdbc-url (with optional string :properties)
  or :data-source. Tables sharing a database/profile share one read transaction.
  Optional :fusion? false offers separate EAV accesses for conformance checks.
  Set :relational? false to keep joins and aggregation in the core engine."
  [accepted profile]
  (ensure! (some? (:compute-context-id profile)) :profile)
  (let [compiled (pm/compiled! accepted)
        profile  (jdbc/profile! profile)
        d        (descriptor accepted profile compiled)]
    (spi/validate-source-info! d)
    (->PostgresSource d
                      accepted
                      profile
                      (atom {:external-requests 0 :live-sessions 0}))))

(defn statistics
  "Cumulative acquisition requests and live sessions; no connection details."
  [source]
  @(:stats source))
