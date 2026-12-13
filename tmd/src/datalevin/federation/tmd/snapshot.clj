(ns ^:no-doc datalevin.federation.tmd.snapshot
  "Column readers and key validation for tech.ml.dataset."
  (:require
   [datalevin.federation.entity-ref :as ref]
   [datalevin.federation.tmd.mapping :refer [ensure!]]
   [datalevin.query.source.value :as value]
   [tech.v3.dataset :as ds]
   [tech.v3.datatype :as dtype])
  (:import
   [java.time Instant]
   [java.util Arrays Date UUID]
   [datalevin.federation.entity_ref EntityRef]
   [datalevin.utl QueryKey$KeyMap]
   [org.eclipse.collections.impl.list.mutable.primitive IntArrayList]
   [org.eclipse.collections.impl.map.mutable.primitive LongIntHashMap
    LongObjectHashMap]
   [org.roaringbitmap RoaringBitmap]
   [tech.v3.dataset Text]
   [tech.v3.datatype Buffer]))

(set! *warn-on-reflection* true)

(defn- validated-value
  [type x check!]
  (let [v (cond (and (= :string type)
                     (instance? Text x))
                (str x)
                (and (= :instant type)
                     (instance? Instant x))
                (do (ensure! (zero? (rem (.getNano ^Instant x) 1000000))
                             :values)
                    (Date/from ^Instant x))
                :else x)]
    (ensure! (value/matches-type? type v check!) :values)
    (if (= :long type) (long v) v)))

(defn- column-reader
  [dataset {:keys [column type]}]
  (let [original (ds/column dataset column)
        ;; A uint64 reader returns values above Long/MAX_VALUE as negative
        ;; longs.
        _ (ensure! (not (and (= :long type)
                             (= :uint64 (dtype/elemwise-datatype original))))
                   :acquisition)
        ^Buffer reader (dtype/->reader original)
        ^RoaringBitmap missing (ds/missing original)]
    (fn [row check!]
      (when-not (.contains missing (int row))
        (when-some [x (.readObject reader row)]
          (validated-value type x (when (= :data type) check!)))))))

(defn- utf8-length
  "The UTF-8 length of s, rejecting the unpaired surrogates the reference
  codec cannot encode."
  ^long [^String s]
  (let [n (.length s)]
    (loop [i     0
           total 0]
      (if (= i n)
        total
        (let [c (int (.charAt s i))]
          (cond (< c 0x80) (recur (inc i) (inc total))
                (< c 0x800) (recur (inc i) (+ total 2))
                (Character/isHighSurrogate (char c))
                (do (ensure! (and (< (inc i) n)
                                  (Character/isLowSurrogate (.charAt s
                                                                     (inc i))))
                             :identity)
                    (recur (+ i 2) (+ total 4)))
                :else (do (ensure! (not (Character/isLowSurrogate (char c)))
                                   :identity)
                          (recur (inc i) (+ total 3)))))))))

(defn- measure
  "The variable-length payload of a key value of type, which together with
  the fixed layout of the key types determines its encoded size."
  [type]
  (case type
    :string utf8-length
    (:keyword :symbol)
    (fn [x] (+ (utf8-length (or (namespace x) "")) (utf8-length (name x))))
    :bytes (fn [^bytes x] (alength x))
    :bigint (fn [x] (count (str x)))
    :bigdec (fn [^BigDecimal x] (count (str (.unscaledValue x))))
    (fn [_] 0)))

(def indexable-types
  "Value types whose query-key equality is the equivalence constants use, so
  an index on them finds every row a pattern matches."
  #{:long :string :keyword :boolean :uuid})

(defn- build-index
  "Rows by value for one column: {:rows-of (fn [v] IntArrayList-or-nil)
  :bytes n}, the lists in ascending row order.
  Checks cancellation every 4096 rows and reserves capacity through
  charge! (delta bytes), which may throw to abort the build; the
  caller retains nothing when it does. Capacity is reserved in
  256 KiB chunks ahead of growth and consumed as keys are inserted:
  a new distinct key's entry and value charge are covered before it
  is retained, so per-key reservation tokens never accumulate."
  [read type n check! charge!]
  (let [long? (= :long type)
        ^LongObjectHashMap longs (when long? (LongObjectHashMap.))
        ^QueryKey$KeyMap values (when-not long? (QueryKey$KeyMap.))
        key-bytes (volatile! 0)
        reserved  (volatile! 0)
        ensure-reserved!
        (fn [rows extra-distinct extra-key-bytes]
          (let [target (+ 256 (* 4 (long rows))
                          (* 80 (+ (if long?
                                     (.size longs)
                                     (.size values))
                                   extra-distinct))
                          (+ (long @key-bytes) extra-key-bytes))]
            (while (< @reserved target)
              (charge! 262144)
              (vswap! reserved + 262144))))]
    (dotimes [row n]
      (when (zero? (bit-and row 4095))
        (check!)
        (ensure-reserved! row 0 0))
      (when-some [v (read row nil)]
        (let [^IntArrayList existing (if long?
                                       (.get longs (long v))
                                       (.get values v))]
          (if existing
            (do (ensure-reserved! (inc row) 0 0)
                (.add existing (int row)))
            (let [key-charge (if long?
                               0
                               (long (value/value-charge v)))]
              (ensure-reserved! (inc row) 1 key-charge)
              (let [l (IntArrayList.)]
                (if long?
                  (.put longs (long v) l)
                  (do (.put values v l)
                      (vswap! key-bytes + key-charge)))
                (.add l (int row))))))))
    (let [lists (if long? (.values longs) (.values values))]
      (doseq [^IntArrayList l lists] (.trimToSize l))
      (ensure-reserved! n 0 0)
      {:rows-of
       (if long? (fn [v] (.get longs (long v))) (fn [v] (.get values v)))

       :bytes (+ 256 (* 4 (long n)) (* 80 (count lists)) (long @key-bytes))})))

(defn capture!
  [dataset {:keys [identity attributes requirements]}]
  (ensure! (ds/dataset? dataset) :acquisition)
  (let [n     (ds/row-count dataset)
        specs (:columns requirements)
        names (set (ds/column-names dataset))]
    (ensure! (and (<= 0 n Integer/MAX_VALUE)
                  (every? #(contains? names (:column %)) specs))
             :acquisition)
    (let [columns
          (into {} (map (fn [spec] [spec (column-reader dataset spec)])) specs)

          key-readers (mapv columns (:key requirements))
          read-key (fn [row] (mapv #(% row nil) key-readers))
          readers
          (into {}
                (map (fn [[attribute body]]
                       [attribute
                        (get columns
                             {:column (get-in body [:extraction :expression 1])
                              :type (:type body)})]))
                attributes)

          make-ref (ref/reference-constructor (:type identity))
          ;; Value indexes are built on first use, one at a time per
          ;; column, and published only once build-index returns: a
          ;; charge! abort leaves nothing cached.
          indexes (atom {})
          locks (into {}
                      (keep (fn [[attribute body]]
                              (when (indexable-types (:type body))
                                [attribute (Object.)])))
                      attributes)
          index! (fn [attribute check! charge!]
                   (or (get @indexes attribute)
                       (locking (locks attribute)
                         (or (get @indexes attribute)
                             (let [index (build-index (readers attribute)
                                                      (get-in attributes
                                                              [attribute :type])
                                                      n
                                                      check!
                                                      charge!)]
                               (swap! indexes assoc attribute index)
                               index)))))
          forget-index! (fn [attribute index]
                          (locking (locks attribute)
                            (when (identical? index (get @indexes attribute))
                              (swap! indexes dissoc attribute)
                              true)))
          checked-ref (fn [key]
                        (try (make-ref key)
                             (catch clojure.lang.ExceptionInfo _
                               (ensure! false :identity))))
          key-types (mapv :type (:key requirements))
          ;; Index rows by key, which also proves key uniqueness. A single
          ;; long key uses a primitive map; other keys index their
          ;; validated values, whose equality matches their references'
          ;; wire equality, so capture builds no per-row references.
          long-key? (= [:long] key-types)
          single? (= 1 (count key-types))
          ^LongIntHashMap longs (when long-key? (LongIntHashMap. (int n)))
          ^QueryKey$KeyMap entities (when-not long-key?
                                      (QueryKey$KeyMap. (int (min n 16777216))))
          measures (mapv measure key-types)
          ;; A fixed-size list is a fraction of a vector's footprint, and
          ;; its
          ;; QueryKey equality and hash agree with the vector a lookup
          ;; decodes.
          index-key (if single? #(nth % 0) #(Arrays/asList (object-array %)))
          [ref-bytes index-bytes type-wire]
          (if long-key?
            ;; A long key's encoded size is largest at an extreme of its
            ;; range.
            (let [[lo hi] (loop [row 0
                                 lo  Long/MAX_VALUE
                                 hi  Long/MIN_VALUE]
                            (if (= row n)
                              [lo hi]
                              (let [k (first (read-key row))]
                                (ensure! (some? k) :identity)
                                (let [k (long k)]
                                  (ensure! (not (.containsKey longs k))
                                           :identity)
                                  (.put longs k (int row))
                                  (recur (inc row) (min lo k) (max hi k))))))
                  ^EntityRef sample (when (pos? n) (checked-ref [lo]))]
              [(if sample
                 (max (.-retained sample)
                      (long (value/-retained-bytes (checked-ref [hi]))))
                 0) (* 24 (long n)) (when sample (.-type-wire sample))])
            ;; A key's encoded size grows with its variable-length payload,
            ;; so
            ;; encoding each new largest key proves every key fits the
            ;; codec and finds the largest reference.
            (loop [row         0
                   widest      -1
                   ref-bytes   0
                   index-bytes 0
                   type-wire   nil]
              (if (= row n)
                [ref-bytes index-bytes type-wire]
                (let [key   (read-key row)
                      _     (ensure! (every? some? key) :identity)
                      width (long (if single?
                                    ((nth measures 0) (nth key 0))
                                    (reduce + (map #(%1 %2) measures key))))
                      ^EntityRef entity (when (> width widest)
                                          (checked-ref key))]
                  (ensure! (nil? (.put entities
                                       (index-key key)
                                       (Integer/valueOf (int row))))
                           :identity)
                  (recur (inc row)
                         (max widest width)
                         (if entity (.-retained entity) ref-bytes)
                         (+ index-bytes
                            64
                            (if single? 0 (+ 32 (* 8 (count key))))
                            (* 2 width)
                            (* 48 (count key)))
                         (if entity (.-type-wire entity) type-wire))))))

          ours? (fn [entity]
                  (and (instance? EntityRef entity)
                       (= type-wire (.-type-wire ^EntityRef entity))))
          row-of-key (if long-key?
                       (fn [key]
                         (let [row (.getIfAbsent longs (long (first key)) -1)]
                           (when-not (neg? row) row)))
                       (fn [key]
                         (some-> (.get entities (index-key key))
                                 long)))]
      {:rows n
       :version (UUID/randomUUID)
       :read-key read-key
       :readers readers
       :make-ref make-ref
       :indexed? (fn [attribute] (contains? locks attribute))
       :index! index!
        :forget-index! forget-index!
       :row-of-ref (fn [entity]
                     (when (ours? entity) (row-of-key (ref/key-tuple entity))))
       ;; The identity value is the key, or the key tuple for a composite
       ;; key.
       :row-of-value
       (fn [v]
         (let [key (if single? [v] v)]
           (when (and (vector? key)
                      (= (count key-types) (count key))
                      (every? true? (map value/matches-type? key-types key)))
             (row-of-key key))))

       ;; The constructor's type metadata, shared by every reference.
       :bytes (+ 4096
                 (* 512 (count columns))
                 index-bytes
                 (* 2 (value/value-charge (:type identity))))
       :ref-bytes ref-bytes})))
