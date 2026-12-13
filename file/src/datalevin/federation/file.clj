(ns datalevin.federation.file
  "Pinned EDN Lines exports and the snapshot runtime for other file formats.
  Files are verified and validated under the query
  quotas before any facts are published; each cursor streams the private copy."
  (:require
   [clojure.java.io :as io]
   [datalevin.federation.entity-ref :as ref]
   [datalevin.federation.file.format :as format]
   [datalevin.federation.mapping :as mapping]
   [datalevin.query.source :as spi]
   [datalevin.query.source.value :as value])
  (:import
   [java.io Closeable InputStream OutputStream]
   [java.nio.channels Channels FileChannel]
   [java.nio.file Files Path OpenOption StandardOpenOption]
   [java.nio.file.attribute FileAttribute]
   [java.security DigestInputStream MessageDigest]
   [java.util HashMap HashSet HexFormat UUID]
   [datalevin.utl QueryKey]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(defn- ensure!
  [condition phase]
  (when-not condition (format/fail! :query-source/invalid phase)))

(defn- hex [^bytes bytes] (.formatHex (HexFormat/of) bytes))

(defn- path-input
  ^InputStream [path]
  (Channels/newInputStream
    (FileChannel/open (.toPath (io/file path))
                      (into-array OpenOption [StandardOpenOption/READ]))))

(def ^:private edn-lines
  {:format :edn-lines/v1
   :reader format/reader
   :scan-label "Pinned EDN Lines export scan"})

(defn- manifest!
  [{:keys [format manifest-fields]} manifest]
  (ensure! (and (= (into #{:format :id :sha256 :bytes :records :max-record-bytes
                           :max-depth}
                         (keys manifest-fields))
                   (set (keys manifest)))
                (= format (:format manifest))
                (uuid? (:id manifest))
                (string? (:sha256 manifest))
                (re-matches #"[0-9a-f]{64}" (:sha256 manifest))
                (nat-int? (:bytes manifest))
                (nat-int? (:records manifest))
                (format/valid-limits? manifest)
                (every? (fn [[k valid?]] (valid? (get manifest k)))
                        manifest-fields))
           :descriptor)
  manifest)

(defn- token-for
  [manifest]
  (str (when-not (= :edn-lines/v1 (:format manifest))
         (str (:format manifest) ":"))
       (:id manifest)
       ":"
       (:sha256 manifest)))

(defn export-token
  "Stable key component for this explicit EDN Lines export ID and content.
  A newly captured export uses a new UUID, including for identical content."
  [manifest]
  (token-for (manifest! edn-lines manifest)))

(defn manifest
  "Explicitly inspect a local EDN Lines file, supplying its export UUID. Reads
  incrementally with bounded records/depth; does not generate identity on
  reopen.
  Optional :max-bytes caps inspection (default 1 GiB), :check-active! cooperates
  with the caller's cancellation/deadline; format limits are recorded.
  The adapter arity is for separately packaged file formats. Its record reader
  may return :metadata declared by the adapter's :manifest-fields validators."
  ([path export-id] (manifest path export-id {}))
  ([path export-id options] (manifest path export-id options edn-lines))
  ([path export-id options adapter]
   (let [limits    (merge format/limits
                          (select-keys options (keys format/limits)))
         max-bytes (get options :max-bytes 1073741824)
         check!    (get options
                        :check-active!
                        (fn []
                          (when (.isInterrupted (Thread/currentThread))
                            (throw (InterruptedException.)))))
         digest    (MessageDigest/getInstance "SHA-256")
         bytes     (volatile! 0)]
     (ensure! (and (uuid? export-id)
                   (format/valid-limits? limits)
                   (nat-int? max-bytes)
                   (ifn? check!)
                   (every? #{:max-record-bytes :max-depth :max-bytes
                             :check-active!}
                           (keys options)))
              :descriptor)
     (check!)
     (with-open [input (DigestInputStream. (path-input path) digest)]
       (let [reader  ((:reader adapter)
                       input
                       limits
                       check!
                       (fn [n]
                         (vreset! bytes (+ (long @bytes) (long n)))
                         (when (> (long @bytes) (long max-bytes))
                           (format/fail! :query-source/limit :acquisition))))
             records (loop [n 0] (if ((:read! reader)) (recur (inc n)) n))]
         (manifest! adapter
                    (merge limits
                           (:metadata reader)
                           {:format (:format adapter)
                            :id export-id
                            :sha256 (hex (.digest digest))
                            :bytes @bytes
                            :records records})))))))

(defn- expression!
  [expression]
  (ensure! (and (vector? expression)
                (case (first expression)
                  :field (and (= 2 (count expression))
                              (or (string? (second expression))
                                  (keyword? (second expression))))
                  :path (and (= 2 (count expression))
                             (vector? (second expression))
                             (seq (second expression))
                             (every? #(or (string? %) (keyword? %))
                                     (second expression)))
                  :record-ordinal (or (= 1 (count expression))
                                      (and (= 2 (count expression))
                                           (contains? #{0 1}
                                                      (second expression))))
                  false))
           :descriptor))

(defn- ordinal-expression?
  [expression]
  (= :record-ordinal (first expression)))

(defn- attributes!
  [adapter export attributes]
  (doseq [attribute (vals attributes)
          :let      [expression (get-in attribute
                                        [:extraction :expression])]]
    (expression! expression)
    (cond
      ;; The record's position is a long in every format, never converted.
      (ordinal-expression? expression)
      (ensure! (and (= :value (get-in attribute [:extraction :shape]))
                    (= :long (:type attribute))
                    (= :one (:cardinality attribute))
                    (= {:version 1} (:conversion attribute)))
               :descriptor)

      (:validate-attribute! adapter)
      ((:validate-attribute! adapter) export attribute)

      :else
      (ensure! (= {:version 1} (:conversion attribute)) :descriptor))))

(defn accept-mapping
  "Normalize an explicit export declaration and manifest to accepted v2.
  Required declaration keys: :relation-id, :source-instance-id, :domain,
  :identity-epoch, :identity-attribute, :scope, and F0 :attributes contracts.
  Field/path extraction preserves EDN types; conversion version 1 does no casts.
  Identity is [export-token, one-based data-record ordinal]. An attribute
  can expose the ordinal as a :long with [:record-ordinal base], where base
  is 1 (the default, as in identity) or 0."
  ([declaration export] (accept-mapping declaration export edn-lines))
  ([declaration export adapter]
   (manifest! adapter export)
   (let [{:keys [relation-id source-instance-id domain identity-epoch
                 identity-attribute attributes scope]}
         declaration]
     (ensure! (and (= #{:relation-id :source-instance-id :domain :identity-epoch
                        :identity-attribute :attributes :scope}
                      (set (keys declaration)))
                   (keyword? domain)
                   (nat-int? identity-epoch))
              :descriptor)
     (let [accepted
           {:representation-version 2
            :relation-id relation-id
            :source-instance-id source-instance-id
            :identity {:type (mapping/entity-type ref/type-contract
                                                  [source-instance-id domain
                                                   identity-epoch]
                                                  [:string :long])
                       :attribute identity-attribute
                       :scope :export
                       :extraction {:shape :key-tuple
                                    :expressions [[:export-token]
                                                  [:record-ordinal]]}}
            :attributes attributes
            :scope scope
            :completion {:domain :finite :extent :all-matches}
            :requirements (select-keys export
                                       [:format :max-record-bytes :max-depth])
            :dependencies {:provider {:name :file/export :version 1}
                           :conversion-version 1
                           :export export}}]
       (mapping/compile-logical-mapping accepted)
       (attributes! adapter export attributes)
       accepted))))

(defn- compiled!
  [adapter accepted]
  (let [compiled (mapping/compile-logical-mapping accepted)
        export   (get-in accepted [:dependencies :export])]
    (manifest! adapter export)
    (ensure! (and (= {:name :file/export :version 1}
                     (get-in accepted [:dependencies :provider]))
                  (= 1 (get-in accepted [:dependencies :conversion-version]))
                  (= :export (get-in accepted [:identity :scope]))
                  (= [:string :long]
                     (get-in accepted [:identity :type :parameters :key-types]))
                  (= [[:export-token] [:record-ordinal]]
                     (get-in accepted [:identity :extraction :expressions]))
                  (= (:requirements accepted)
                     (select-keys export
                                  [:format :max-record-bytes :max-depth])))
             :descriptor)
    (attributes! adapter export (:attributes accepted))
    compiled))

(defn- extract
  [row ordinal expression]
  (case (first expression)
    :field (get row (second expression))
    :record-ordinal (- (long ordinal) (- 1 (long (get expression 1 1))))
    :path (reduce (fn [current key]
                    (cond (nil? current) (reduced nil)
                          (map? current) (get current key)
                          :else (format/fail! :query-source/invalid :values)))
                  row
                  (second expression))))

(defn- record-projector
  [compiled convert]
  (let [projector  (mapping/fact-projector compiled)
        attributes (get-in compiled [:accepted :attributes])]
    (fn [token ordinal row attribute]
      (try (if-let [contract (get attributes attribute)]
             (let [expression (get-in contract [:extraction :expression])
                   raw        (extract row ordinal expression)
                   v          (if (and convert
                                       (not (ordinal-expression? expression)))
                                (convert contract raw)
                                raw)]
               (projector [token ordinal] {attribute v} #{attribute}))
             (projector [token ordinal] {} #{}))
           (catch clojure.lang.ExceptionInfo e
             (if (#{:federation/mapping :federation/entity-ref}
                  (:error (ex-data e)))
               (format/fail! :query-source/invalid :values)
               (throw e)))))))

(defn- active!
  [state control]
  (spi/check-active! control)
  (when (:closed? @state) (format/fail! :query-source/invalid :execution))
  (when (:cancelled? @state) (format/fail! :query-source/cancelled :execution)))

(defn- cleanup!
  [actions]
  (let [failure (volatile! nil)]
    (doseq [action actions]
      (try (action)
           (catch Throwable e
             (if-let [^Throwable old @failure]
               (.addSuppressed old e)
               (vreset! failure e)))))
    (when-let [e @failure] (throw e))))

(defn- close-once
  [resource]
  (let [owned (atom resource)]
    #(let [[resource _] (swap-vals! owned (constantly nil))]
       (when resource (.close ^Closeable resource)))))

(defn- scratch-bytes
  ^long [export]
  (+ 32768 (* 128 (long (:max-record-bytes export)))))

(def ^:private distinct-cap
  "Distinct values tracked per attribute during validation."
  16384)

(def ^:private distinct-chunk
  "Distinct values charged per retained-bytes reservation."
  1024)

(defn- tracking!
  "Reserve room for another chunk of distinct values. Statistics are
  optional: when the budget is short, tracking stops and the counts that
  need it are reported as capped."
  [control tracking]
  (try (swap! tracking update :reservations conj
              (spi/reserve! control {:retained-bytes
                                     (* 64 (long distinct-chunk))}))
       true
       (catch clojure.lang.ExceptionInfo e
         (if (= :query-source/limit (:error (ex-data e)))
           (do (swap! tracking assoc :stopped? true) false)
           (throw e)))))

(defn- attribute-statistics!
  "Count one record's facts per attribute and track distinct values, up to
  the cap, by hash. Validation projects every value anyway."
  [control tracking ^HashMap counts ^HashMap seen attribute projected]
  ;; The projection also carries the record's identity fact.
  (let [facts (filterv #(= attribute (nth % 1)) projected)]
    (.put counts attribute (+ (long (.getOrDefault counts attribute 0))
                              (count facts)))
    (let [^HashSet values (.computeIfAbsent seen attribute
                                            (reify java.util.function.Function
                                              (apply [_ _] (HashSet.))))]
      (doseq [fact facts
              :let [n (.size values)]]
        (when (and (< n (long distinct-cap))
                   (not (:stopped? @tracking))
                   ;; The first value of each chunk reserves the chunk.
                   (or (pos? (rem n (long distinct-chunk)))
                       (contains? (:chunks @tracking) [attribute n])
                       (and (tracking! control tracking)
                            (swap! tracking update :chunks conj
                                   [attribute n]))))
          (.add values (hash (nth fact 2))))))))

(defn- pin!
  [adapter compiled project profile request stats]
  (let [control     (:control request)
        export      (get-in compiled [:accepted :dependencies :export])
        token       (token-for export)
        reservation (spi/reserve! control
                                  {:spill-bytes (:bytes export)
                                   :retained-bytes (scratch-bytes export)})
        path        (volatile! nil)
        started     (System/nanoTime)]
    (try
      (vreset! path
               (if-let [directory (:spool-directory profile)]
                 (Files/createTempFile (.toPath (io/file directory))
                                       "dtlv-export-"
                                       ".tmp"
                                       (make-array FileAttribute 0))
                 (Files/createTempFile "dtlv-export-"
                                       ".tmp"
                                       (make-array FileAttribute 0))))
      (with-open [^Closeable limiter (spi/request-limiter
                                       control
                                       {:max-concurrent-requests 1
                                        :rate-limit nil})
                  ^Closeable _       (spi/acquire-request! limiter)]
        (swap! stats update :acquisitions inc)
        (let [supplied (if-let [open (:open-input profile)]
                         (open request)
                         (path-input (:path profile)))
              _ (when-not (instance? InputStream supplied)
                  (when (instance? Closeable supplied)
                    (.close ^Closeable supplied))
                  (ensure! false :acquisition))
              ^InputStream input supplied
              close-input! (close-once input)]
          (try
            (with-open [^OutputStream output (io/output-stream (.toFile ^Path
                                                                        @path))]
              (let [close-output! (close-once output)
                    registration  (spi/register-cancel!
                                    control
                                    (fn [_]
                                      (cleanup! [close-input! close-output!])))
                    digest        (MessageDigest/getInstance "SHA-256")
                    buffer        (byte-array 8192)]
                (try
                  (loop [bytes 0]
                    (spi/check-active! control)
                    (let [n (.read input buffer 0 (alength buffer))]
                      (cond (neg? n) (when-not (and (= bytes (:bytes export))
                                                    (= (hex (.digest digest))
                                                       (:sha256 export)))
                                       (format/fail! :query-source/snapshot-lost
                                                     :acquisition))
                            (zero? n) (format/fail! :query-source/provider
                                                    :acquisition)
                            :else (let [total (+ bytes n)]
                                    (swap! stats update :read-bytes + n)
                                    (when (> total (long (:bytes export)))
                                      (format/fail! :query-source/snapshot-lost
                                                    :acquisition))
                                    (.update digest buffer 0 n)
                                    (.write output buffer 0 n)
                                    (recur total)))))
                  (finally (spi/unregister-cancel! registration)))))
            (finally (close-input!)))))
      ;; Validate all records before publishing the view, including rows
      ;; that a selective query or LIMIT would never reach. One record
      ;; lives at a time. Planning statistics come from the same pass.
      (let [attributes (keys (get-in compiled [:accepted :attributes]))
            counts     (HashMap.)
            seen       (HashMap.)
            tracking   (atom {:reservations []
                                  :chunks #{}
                                  :stopped? (false? (:statistics? profile))})
            validating (System/nanoTime)]
        (try
          (with-open [input (path-input (.toFile ^Path @path))]
            (let [close-input! (close-once input)
                  registration (spi/register-cancel! control
                                                     (fn [_] (close-input!)))]
              (try (let [reader  ((:reader adapter)
                                   input
                                   export
                                   #(spi/check-active! control)
                                   (fn [_]))
                         fields  (keys (:manifest-fields adapter))
                         _       (ensure! (= (or (:metadata reader) {})
                                             (select-keys export fields))
                                          :acquisition)
                         records (loop [ordinal 1]
                                   (spi/check-active! control)
                                   (if-let [row ((:read! reader))]
                                     (do (doseq [attribute attributes]
                                           (spi/check-active! control)
                                           (attribute-statistics!
                                             control tracking counts seen
                                             attribute
                                             (project token ordinal row
                                                      attribute)))
                                         (recur (inc ordinal)))
                                     (dec ordinal)))]
                     (when-not (= records (:records export))
                       (format/fail! :query-source/incomplete :acquisition))
                     (swap! stats update :validated-records + records))
                   (finally (spi/unregister-cancel! registration)))))
          (spi/check-active! control)
          {:path @path
           :reservation reservation
           :statistics
           {:records (:records export)
            :scan-ns (- (System/nanoTime) validating)
            :observed-at-ms (System/currentTimeMillis)
            :attributes
            (into {}
                  (map (fn [attribute]
                         (let [values (.get seen attribute)
                             d      (if values
                                      (long (.size ^HashSet values))
                                      0)]
                           [attribute
                            {:facts (long (.getOrDefault counts attribute 0))
                             :distinct d
                             :cardinality (get-in compiled
                                                    [:accepted :attributes
                                                     attribute
                                                     :cardinality])
                             :capped? (or (:stopped? @tracking)
                                          (>= d (long distinct-cap)))}])))
                  attributes)}}
          (finally (run! spi/release! (:reservations @tracking)))))
      (catch Throwable e
        (swap! stats update :failures inc)
        (try (cleanup! [(fn [] (when @path (Files/deleteIfExists ^Path @path)))
                        #(spi/release! reservation)])
             (catch Throwable cleanup-error (.addSuppressed e cleanup-error)))
        (spi/check-active! control)
        (throw e))
      (finally
        (swap! stats update :elapsed-ns + (- (System/nanoTime) started))))))

(defn- columns
  [descriptor clause]
  (let [attribute (second (second (:terms clause)))
        types     (get-in descriptor [:pattern-contract :attributes attribute])]
    (ensure! types :clauses)
    (reduce (fn [out [term type]]
              (if (and (= :var (first term))
                       (not-any? #(= (second term) (:variable %)) out))
                (conj out {:variable (second term) :type type :nullable? false})
                out))
            []
            (map vector
                 (:terms clause)
                 [(:entity-type types) :keyword (:value-type types)]))))

(defn- matching-row
  [plan fact]
  (let [bindings (:bindings plan)
        match    (reduce
                   (fn [bound [term x]]
                     (when bound
                       (case (first term)
                         :ignore bound
                         :const (when (QueryKey/equiv (second term) x) bound)
                         :var
                         (let [variable (second term)]
                           (if (contains? bound variable)
                             (when (if (contains? bindings variable)
                                     (QueryKey/equals (get bound variable) x)
                                     (QueryKey/equiv (get bound variable) x))
                               bound)
                             (assoc bound variable x))))))
                   bindings
                   (map vector (get-in plan [:clause :terms]) fact))]
    (when match (mapv match (map :variable (:columns plan))))))

(defn- next-row!
  [cursor check!]
  (let [{:keys [state metrics plan reader project token]} cursor]
    (loop []
      (check!)
      (let [{:keys [pending remaining eof? ordinal]} @state]
        (cond pending pending
              (seq remaining)
              (let [fact (first remaining)]
                (swap! state assoc :remaining (subvec remaining 1))
                (if-let [row (matching-row plan fact)]
                  (do (swap! state assoc :pending row) row)
                  (recur)))
              eof? nil
              :else
              (if-let [row ((:read! @reader))]
                (do (swap! metrics update :read-rows inc)
                    (swap! state assoc
                      :remaining
                      (project token
                               ordinal
                               row
                               (second (second (get-in plan [:clause :terms]))))
                      :ordinal (inc (long ordinal)))
                    (recur))
                (do (swap! state assoc :eof? true :remaining []) nil)))))))

(def ^:private empty-vector-charge (long (value/value-charge [])))

(defrecord Cursor [project token plan request reader close-input! state
                   session-state metrics reservation deregister!]
  spi/IQuerySourceCursor
  (-next-batch! [this {:keys [control max-rows max-bytes]}]
    (ensure! (and (identical? control (:control request))
                  (pos-int? max-rows)
                  (pos-int? max-bytes))
             :fetch)
    (let [check!  #(do (active! state control) (active! session-state control))
          started (System/nanoTime)
          columns (:columns plan)]
      (locking state
        (try
          (check!)
          (let [first-row    (next-row! this check!)
                first-charge (when first-row
                               (long (spi/batch-charge-bytes columns
                                                             [first-row])))
                _            (when (and first-charge
                                        (> (long first-charge)
                                           (long max-bytes)))
                               (format/fail! :query-source/limit :batch))
                window       (max (long (or first-charge 0))
                                  (min (long max-bytes) 65536))
                ;; Admit the bounded output window before retaining any
                ;; rows. The reservation is conservative; byte-count
                ;; measures values.
                output       (when first-row
                               (spi/reserve! control
                                             {:retained-bytes window
                                              :in-flight-batches 1}))]
            (try
              (let [[rows bytes]
                    (if-not first-row
                      [[] 0]
                      (loop [rows  []
                             bytes 0]
                        (check!)
                        (if (= (count rows) (long max-rows))
                          [rows bytes]
                          (if-let [row (next-row! this check!)]
                            (let [candidate
                                  (if (empty? rows)
                                    (long first-charge)
                                    (+ bytes
                                       (- (long (value/value-charge [row]))
                                          (long empty-vector-charge))))]
                              (if (> candidate window)
                                [rows bytes]
                                (let [owned (value/owned-copy row check!)]
                                  (swap! state assoc :pending nil)
                                  (recur (conj rows owned) candidate))))
                            [rows bytes]))))

                    exhausted? (boolean (and (:eof? @state)
                                             (empty? (:remaining @state))
                                             (nil? (:pending @state))))]
                (check!)
                (swap! metrics #(-> %
                                    (update :batches inc)
                                    (update :rows + (count rows))
                                    (update :charged-bytes + bytes)))
                {:columns columns
                 :rows rows
                 :row-count (count rows)
                 :byte-count bytes
                 :reservation output
                 :exhausted? exhausted?})
              (catch Throwable e
                (when output (spi/release! output))
                (throw e))))
          (finally (swap! metrics update
                     :elapsed-ns
                     +
                     (- (System/nanoTime) started)))))))
  (-cursor-metrics [_] @metrics)
  (-close-cursor! [this]
    (let [[before _]
          (swap-vals! state assoc :closed? true :remaining [] :pending nil)]
      (when-not (:closed? before)
        (cleanup! [close-input! #(reset! reader nil) #(spi/release! reservation)
                   #(deregister! this)])))
    nil))

(defrecord Session [owner descriptor adapter compiled project request info state
                    reservations path registration stats]
  spi/IQuerySourceSession
  (-session-info [_] info)
  (-open-cursor [_ open]
    (let [control (:control request)]
      (locking state
        (active! state control)
        (when-not (= (:definition-fingerprint descriptor)
                     (:definition-fingerprint open))
          (format/fail! :query-source/stale-definition :open))
        (let [plan   (get-in @state [:plans (:plan open)])
              common [:control :query-id :spi-version :features :authorization
                      :consistency :limits]]
          (ensure! (and plan
                        (= (:id plan) (:alternative-id open))
                        (= (:source-symbol plan) (:source-symbol open))
                        (= (:scope-id plan) (:scope-id open))
                        (= (:region-id plan) (:region-id open))
                        (= (select-keys request common)
                           (select-keys open common))
                        (not (contains? open :bindings))
                        (empty? (:cursors @state)))
                   :open)
          (let [export      (get-in compiled [:accepted :dependencies :export])
                reservation (spi/reserve! control
                                          {:retained-bytes (scratch-bytes
                                                             export)})]
            (try
              (let [input        (path-input (.toFile ^Path path))
                    close-input! (close-once input)]
                (try
                  (let [metrics      (atom {:batches 0
                                            :rows 0
                                            :charged-bytes 0
                                            :read-rows 0
                                            :read-bytes 0
                                            :external-requests 0
                                            :elapsed-ns 0})
                        cursor-state (atom {:remaining [] :ordinal 1})
                        check!       #(do (active! state control)
                                          (active! cursor-state control))
                        reader       ((:reader adapter)
                                       input
                                       export
                                       check!
                                       #(swap! metrics update
                                          :read-bytes
                                          +
                                          (long %)))
                        cursor       (->Cursor
                                       project
                                       (:data-version info)
                                       plan
                                       request
                                       (atom reader)
                                       close-input!
                                       cursor-state
                                       state
                                       metrics
                                       reservation
                                       #(swap! state update :cursors disj %))]
                    (swap! state update :cursors conj cursor)
                    cursor)
                  (catch Throwable e (close-input!) (throw e))))
              (catch Throwable e (spi/release! reservation) (throw e))))))))
  (-cancel-session! [_ _]
    (let [[before _] (swap-vals! state assoc :cancelled? true)]
      (doseq [cursor (:cursors before)] ((:close-input! cursor))))
    nil)
  (-close-session! [_]
    (let [[before _]
          (swap-vals! state assoc :closed? true :cursors #{} :plans {})]
      (when-not (:closed? before)
        (cleanup! (concat
                    [(fn []
                       (when-let [r @registration] (spi/unregister-cancel! r)))]
                    (map #(fn [] (spi/-close-cursor! %)) (:cursors before))
                    [#(Files/deleteIfExists ^Path path)]
                    (map #(fn [] (spi/release! %)) @reservations)
                    [#(reset! reservations [])
                     #(swap! stats update :live-spools dec)]))))
    nil))

(defn- unknown-estimate
  []
  (merge (zipmap [:startup-ns :run-ns :rows :row-bytes :requests-per-open
                  :transfer-bytes :peak-retained-bytes]
                 (repeat nil))
         {:confidence :unknown
          :provenance
          {:kind :unknown :id nil :observed-at-ms nil :valid-for-ms nil}}))

(defn- scan-estimate
  "Rows one scan of `clause` returns, from the statistics of this session's
  pinned snapshot: exact for an enumeration, facts per distinct value for
  a constant or bound value, and facts per record for a bound entity.
  A bound entity is exact only for a cardinality-one attribute every
  record carries, where it always produces its one fact."
  [statistics bindings clause]
  (let [[entity-term attribute-term value-term] (:terms clause)
        {:keys [facts distinct cardinality capped?]}
        (get-in statistics [:attributes (second attribute-term)])
        records (:records statistics)]
    (if (nil? facts)
      (unknown-estimate)
      (let [known?        (fn [[tag x]]
                            (or (= :const tag)
                                (and (= :var tag)
                                     (contains? bindings x))))
            entity-bound? (known? entity-term)
            value-known?  (known? value-term)
            exact-one?    (and entity-bound?
                               (= :one cardinality)
                               (some? records)
                               (pos? (long records))
                               (= facts (long records)))
            averaged?     (and (not exact-one?)
                               (or entity-bound? value-known?))]
        (merge (unknown-estimate)
               {:rows (double
                       (cond exact-one?   1
                             entity-bound? (/ (double facts)
                                              (max 1 (long (or records 0))))
                             averaged?    (/ (double facts)
                                             (max 1 (long distinct)))
                             :else        facts))
                :run-ns (:scan-ns statistics)
                :requests-per-open 0
                :confidence (if (and averaged? capped?) :medium :high)
                :provenance {:kind (if averaged? :statistics :exact)
                             :id "file-acquisition-v1"
                             :observed-at-ms (:observed-at-ms statistics)
                             :valid-for-ms nil}})))))

(defrecord ExportSource [descriptor adapter compiled project profile claimed
                         stats]
  spi/IQuerySourceEstimation
  (-estimation-info [this session request]
    ;; A pinned file has exact counts already and needs no probes. Its scan
    ;; is one local pass, priced by the validation pass that read it.
    (locking (:state session)
      (ensure! (and (identical? this (:owner session))
                    (= descriptor (:source-descriptor request)))
               :planning)
      (when-let [statistics (:statistics @(:state session))]
        (let [rows (keep #(when (= :pattern (:kind %))
                            (:rows (scan-estimate statistics
                                                  (:bindings request)
                                                  %)))
                         (:clauses request))]
          {:rows (when (seq rows) (reduce min rows))
           :relation-rows (some-> (:records statistics) double)
           :batch-rows 4096
           :request-ns (:scan-ns statistics)
           :probe-requests 0
           :estimated-ns 0}))))
  (-prepare-estimates [_ _ _ _] nil)
  spi/IQuerySource
  (-source-info [_] descriptor)
  (-open-session [this request]
    (let [control (:control request)]
      (spi/check-active! control)
      (ensure! (and (= 2 (:spi-version request))
                    (#{:snapshot :statement :best-effort}
                     (:consistency request))
                    (= #{} (:features request))
                    (seq (:source-descriptors request))
                    (every? #(= descriptor %) (:source-descriptors request)))
               :acquisition)
      (when (and (= :once (:reopen profile))
                 (not (compare-and-set! claimed false true)))
        (format/fail! :query-source/snapshot-lost :acquisition))
      (let [metadata (spi/reserve! control
                                   {:retained-bytes (+ 4096
                                                       (long (value/value-charge
                                                               [descriptor
                                                                compiled])))})
            pinned   (volatile! nil)
            session  (volatile! nil)]
        (try
          (vreset! pinned (pin! adapter compiled project profile request stats))
          (swap! stats update :live-spools inc)
          (let [export   (get-in compiled [:accepted :dependencies :export])
                info     (merge (select-keys descriptor
                                             [:source-instance-id
                                              :compute-context-id])
                                {:spi-version 2
                                 :features #{}
                                 :consistency :snapshot
                                 :session-id (UUID/randomUUID)
                                 :authorization-token :caller-export-profile
                                 :acquired-at-ms (System/currentTimeMillis)
                                 :data-version (token-for export)
                                 :consumption {:opens :many :max-open-cursors 1}
                                 :request-constraints
                                 {:max-concurrent-requests 1 :rate-limit nil}})
                acquired (->Session this
                                    descriptor
                                    adapter
                                    compiled
                                    project
                                    request
                                    info
                                    (atom {:plans {} :cursors #{}
                                           :statistics
                                           (when-not (false?
                                                       (:statistics? profile))
                                             (:statistics @pinned))})
                                    (atom [metadata (:reservation @pinned)])
                                    (:path @pinned)
                                    (atom nil)
                                    stats)]
            (vreset! session acquired)
            (reset! (:registration acquired)
              (spi/register-cancel! control #(spi/-cancel-session! acquired %)))
            (spi/check-active! control)
            acquired)
          (catch Throwable e
            (try (if @session
                   (spi/-close-session! @session)
                   (cleanup! (concat
                               [#(spi/release! metadata)]
                               (when @pinned
                                 [#(Files/deleteIfExists ^Path (:path @pinned))
                                  #(spi/release! (:reservation @pinned))
                                  #(swap! stats update :live-spools dec)]))))
                 (catch Throwable cleanup-error
                   (.addSuppressed e cleanup-error)))
            (throw e))))))
  (-plan-source [this session request]
    (let [state   (:state session)
          control (:control request)]
      (locking state
        (active! state control)
        (ensure! (and (identical? this (:owner session))
                      (= descriptor (:source-descriptor request))
                      (= 2 (:spi-version request))
                      (identical? control (get-in session [:request :control]))
                      (= (:query-id request)
                         (get-in session [:request :query-id]))
                      (= (:scope-id request) (get-in descriptor [:scope :id])))
                 :planning)
        {:alternatives
         (mapv
           (fn [clause]
             (let [columns     (columns descriptor clause)
                   plan        (merge {:id (keyword "export-scan"
                                                    (str (:id clause)))
                                       :clause clause
                                       :columns columns}
                                      (select-keys request
                                                   [:source-symbol :region-id
                                                    :scope-id :bindings]))
                   reservation (spi/reserve!
                                 control
                                 {:retained-bytes
                                  (+ 2048
                                     (* 2 (long (value/value-charge plan))))})]
               (try (let [handle (Object.)
                          owned  (value/owned-copy plan
                                                   #(active! state control))]
                      (swap! state assoc-in [:plans handle] owned)
                      (swap! (:reservations session) conj reservation)
                      {:id (:id plan)
                       :plan handle
                       :covers #{(:id clause)}
                       :prefilters #{}
                       :requires []
                       :columns columns
                       :scope-id (:scope-id request)
                       :completion :all-bindings
                       :access {:kind :attribute-enumeration
                                :anchor-clause (:id clause)}
                       :properties
                       {:replay :identical :ordering [] :blocking-state :none}

                       :constraints {:max-binding-rows 256
                                     :max-binding-bytes 262144
                                     :max-request-binding-rows 256}
                       :estimate (scan-estimate (:statistics @state)
                                                (:bindings request)
                                                clause)
                       :explain {:label (:scan-label adapter)}})
                    (catch Throwable e (spi/release! reservation) (throw e)))))
           (filter #(= :pattern (:kind %)) (:clauses request)))}))))

(defn source
  "Create an export source without I/O. accepted is a saved/normalized mapping.
  Profile requires :compute-context-id and either :path or :open-input fn.
  An opener receives the SPI acquisition request and must return an InputStream
  promptly, using its control to bound setup. The adapter owns the returned
  stream. :reopen :once consumes one acquisition attempt; :many is the default.
  :spool-directory optionally selects a private local scratch directory.
  Exact scan counts gathered while validating guide planning; set
  :statistics? false to report unknown counts instead.
  Offers scan accesses only, exact snapshot replay, and no provider fusion."
  ([accepted profile] (source accepted profile edn-lines))
  ([accepted profile adapter]
   (let [compiled   (compiled! adapter accepted)
         descriptor (mapping/source-info accepted
                                         (:compute-context-id profile))]
     (ensure! (and (map? profile)
                   (not= (contains? profile :path)
                         (contains? profile :open-input))
                   (or (string? (:path profile)) (fn? (:open-input profile)))
                   (some? (:compute-context-id profile))
                   (#{:once :many} (get profile :reopen :many))
                   (or (not (contains? profile :spool-directory))
                       (string? (:spool-directory profile)))
                   (boolean? (get profile :statistics? true))
                   (every? #{:path :open-input :compute-context-id :reopen
                             :spool-directory :statistics?}
                           (keys profile)))
              :descriptor)
     (->ExportSource descriptor
                     adapter
                     compiled
                     (record-projector compiled (:convert adapter))
                     profile
                     (atom false)
                     (atom {:acquisitions 0
                            :read-bytes 0
                            :validated-records 0
                            :elapsed-ns 0
                            :failures 0
                            :live-spools 0})))))

(defn statistics
  "Cumulative acquisition work, separately from SPI cursor metrics. Contains
  counts only, including live temporary copies; no paths, records, or handles."
  [^ExportSource source]
  @(:stats source))
