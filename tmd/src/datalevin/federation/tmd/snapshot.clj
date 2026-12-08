(ns ^:no-doc datalevin.federation.tmd.snapshot
  "Column readers and key validation for tech.ml.dataset."
  (:require [datalevin.federation.entity-ref :as ref]
            [datalevin.federation.tmd.mapping :refer [ensure!]]
            [datalevin.query.source.value :as value]
            [tech.v3.dataset :as ds]
            [tech.v3.datatype :as dtype])
  (:import [java.time Instant]
           [java.util Date HashSet UUID]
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
          seen (HashSet.)
          ref-bytes (loop [row 0 maximum 0]
                      (if (= row n)
                        maximum
                        (let [key (read-key row)
                              _ (ensure! (every? some? key) :identity)
                              entity (make-ref key)]
                          (ensure! (.add seen entity) :identity)
                          (recur (inc row) (long (max maximum (value/-retained-bytes entity)))))))]
      {:rows n :version (UUID/randomUUID) :read-key read-key :readers readers :make-ref make-ref
       :bytes (+ 4096 (* 512 (count columns))) :ref-bytes ref-bytes})))
