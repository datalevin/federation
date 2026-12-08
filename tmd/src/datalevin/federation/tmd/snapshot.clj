(ns ^:no-doc datalevin.federation.tmd.snapshot
  "Owned column snapshots and key validation for tech.ml.dataset."
  (:require [datalevin.federation.entity-ref :as ref]
            [datalevin.federation.tmd.mapping :refer [ensure!]]
            [datalevin.query.source.value :as value]
            [tech.v3.dataset :as ds]
            [tech.v3.datatype :as dtype])
  (:import [java.lang.reflect Array]
           [java.time Instant]
           [java.util BitSet Date HashSet UUID]
           [org.roaringbitmap RoaringBitmap]
           [tech.v3.dataset Text]
           [tech.v3.datatype Buffer]))

(set! *warn-on-reflection* true)

(def ^:private primitive-width {:long 8 :double 8 :float 4 :boolean 1})

(defn- stored-value [type x]
  (let [v (cond
            (and (= :string type) (instance? Text x)) (str x)
            (and (= :instant type) (instance? Instant x))
            (do (ensure! (zero? (rem (.getNano ^Instant x) 1000000)) :values)
                (Date/from ^Instant x))
            :else x)]
    (ensure! (value/matches-type? type v) :values)
    (if (primitive-width type) v (value/owned-copy v))))

(defn- copy-column! [dataset {:keys [column type]} n]
  (let [original (ds/column dataset column)
        ^Buffer reader (dtype/->reader original)
        ^RoaringBitmap missing (ds/missing original)
        present (BitSet. (int n))
        width (primitive-width type)
        values (case type
                 :long (long-array n)
                 :double (double-array n)
                 :float (float-array n)
                 :boolean (boolean-array n)
                 (object-array n))
        bytes (loop [row 0 total (+ 512 (* n (or width 8)) (* 8 (quot (+ n 63) 64)))]
                (if (= row n)
                  total
                  (let [x (when-not (.contains missing (int row)) (.readObject reader row))]
                    (if (some? x)
                      (let [v (stored-value type x)]
                        (Array/set values (int row) v)
                        (.set present (int row))
                        (recur (inc row) (if width total (+' total (value/value-charge v)))))
                      (recur (inc row) total)))))]
    {:read (fn [row] (when (.get present (int row)) (Array/get values (int row)))) :bytes bytes}))

(defn capture! [dataset {:keys [identity attributes requirements]}]
  (ensure! (ds/dataset? dataset) :acquisition)
  (let [n (ds/row-count dataset)
        specs (:columns requirements)
        names (set (ds/column-names dataset))]
    (ensure! (and (<= 0 n Integer/MAX_VALUE) (every? #(contains? names (:column %)) specs)) :acquisition)
    (let [columns (into {} (map (fn [spec] [spec (copy-column! dataset spec n)])) specs)
          key-readers (mapv #(get-in columns [% :read]) (:key requirements))
          read-key (fn [row] (mapv #(% row) key-readers))
          readers (into {}
                        (map (fn [[attribute body]]
                               [attribute (get-in columns [{:column (get-in body [:extraction :expression 1])
                                                            :type (:type body)} :read])])) attributes)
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
       :bytes (reduce +' 4096 (map :bytes (vals columns))) :ref-bytes ref-bytes})))
