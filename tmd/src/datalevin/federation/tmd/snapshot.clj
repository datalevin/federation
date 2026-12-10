(ns ^:no-doc datalevin.federation.tmd.snapshot
  "Column readers and key validation for tech.ml.dataset."
  (:require [datalevin.federation.entity-ref :as ref]
            [datalevin.federation.tmd.mapping :refer [ensure!]]
            [datalevin.query.source.value :as value]
            [tech.v3.dataset :as ds]
            [tech.v3.datatype :as dtype])
  (:import [java.time Instant]
           [java.util Date HashMap UUID]
           [datalevin.federation.entity_ref EntityRef]
           [org.eclipse.collections.impl.map.mutable.primitive LongIntHashMap]
           [org.roaringbitmap RoaringBitmap]
           [tech.v3.dataset Text]
           [tech.v3.datatype Buffer]))

(set! *warn-on-reflection* true)

(defn- validated-value [type x check!]
  (let [v (cond
            (and (= :string type) (instance? Text x)) (str x)
            (and (= :instant type) (instance? Instant x))
            (do (ensure! (zero? (rem (.getNano ^Instant x) 1000000)) :values)
                (Date/from ^Instant x))
            :else x)]
    (ensure! (value/matches-type? type v check!) :values)
    (if (= :long type) (long v) v)))

(defn- column-reader [dataset {:keys [column type]}]
  (let [original (ds/column dataset column)
        ;; A uint64 reader returns values above Long/MAX_VALUE as negative longs.
        _ (ensure! (not (and (= :long type) (= :uint64 (dtype/elemwise-datatype original)))) :acquisition)
        ^Buffer reader (dtype/->reader original)
        ^RoaringBitmap missing (ds/missing original)]
    (fn [row check!]
      (when-not (.contains missing (int row))
        (when-some [x (.readObject reader row)]
          (validated-value type x (when (= :data type) check!)))))))

(defn capture! [dataset {:keys [identity attributes requirements]}]
  (ensure! (ds/dataset? dataset) :acquisition)
  (let [n (ds/row-count dataset)
        specs (:columns requirements)
        names (set (ds/column-names dataset))]
    (ensure! (and (<= 0 n Integer/MAX_VALUE) (every? #(contains? names (:column %)) specs)) :acquisition)
    (let [columns (into {} (map (fn [spec] [spec (column-reader dataset spec)])) specs)
          key-readers (mapv columns (:key requirements))
          read-key (fn [row] (mapv #(% row nil) key-readers))
          readers (into {}
                        (map (fn [[attribute body]]
                               [attribute (get columns {:column (get-in body [:extraction :expression 1])
                                                        :type (:type body)})])) attributes)
          make-ref (ref/reference-constructor (:type identity))
          ;; Index rows by entity, which also proves key uniqueness. A single
          ;; long key, which denotes its reference exactly, uses a primitive map.
          long-key? (= [:long] (mapv :type (:key requirements)))
          ^LongIntHashMap longs (when long-key? (LongIntHashMap. (int n)))
          ^HashMap entities (when-not long-key? (HashMap. (int (min n 16777216))))
          [ref-bytes index-bytes]
          (loop [row 0 maximum 0 index-bytes 0]
            (if (= row n)
              [maximum index-bytes]
              (let [key (read-key row)
                    _ (ensure! (every? some? key) :identity)
                    ^EntityRef entity (make-ref key)]
                (if long-key?
                  (let [k (long (first key))]
                    (ensure! (not (.containsKey longs k)) :identity)
                    (.put longs k (int row)))
                  (ensure! (nil? (.put entities entity (Integer/valueOf (int row)))) :identity))
                (recur (inc row) (long (max maximum (value/-retained-bytes entity)))
                       (if long-key? index-bytes
                           (+ index-bytes 128 (.length ^String (.-key-wire entity))))))))
          row-of-ref (if long-key?
                       (fn [entity]
                         (let [row (.getIfAbsent longs (long (first (ref/key-tuple entity))) -1)]
                           (when-not (neg? row) row)))
                       (fn [entity] (some-> (.get entities entity) long)))]
      {:rows n :version (UUID/randomUUID) :read-key read-key :readers readers :make-ref make-ref
       :row-of-ref row-of-ref
       ;; The identity value is the key, or the key tuple for a composite key.
       :row-of-value (fn [v]
                       (let [key (if (= 1 (count key-readers)) [v] v)]
                         (when-let [entity (try (make-ref key) (catch clojure.lang.ExceptionInfo _ nil))]
                           (row-of-ref entity))))
       :bytes (+ 4096 (* 512 (count columns)) (if long-key? (* 24 (long n)) index-bytes))
       :ref-bytes ref-bytes})))
