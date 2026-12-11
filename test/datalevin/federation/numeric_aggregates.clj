(ns datalevin.federation.numeric-aggregates
  "Run Datalevin's shared numeric aggregate vectors through a query source.
  See doc/query.md#numeric-aggregate-contract in Datalevin."
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.test :refer [is testing]]
   [datalevin.core :as d])
  (:import
   [java.sql Connection]))

(def cases
  (edn/read-string
    (slurp (io/file "../datalevin/test/data/numeric-aggregates.edn"))))

(defn insert!
  "Insert ordered inputs as rows (id, x), id counting from zero."
  [^Connection conn table inputs]
  (with-open [stmt (.prepareStatement conn
                                      (str "INSERT INTO " table
                                           " (id, x) VALUES (?, ?)"))]
    (doseq [[i x] (map-indexed vector inputs)]
      (.setLong stmt 1 (long i))
      (cond (instance? Float x) (.setFloat stmt 2 (float x))
            (double? x) (.setDouble stmt 2 (double x))
            :else (.setLong stmt 2 (long x)))
      (.executeUpdate stmt))))

(defn- delegated?
  [q source]
  (boolean (some #(= :relational-v1 (:policy %))
                 (:regions (d/explain {:run? false} q source)))))

(defn- category
  [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (:error (ex-data e)))))

(defn- same?
  "Boxed equals checks type and zero sign and canonicalizes NaNs."
  [expected actual]
  (.equals ^Object expected actual))

(def ^:private sum-avg
  '[:find (sum ?x) (avg ?x) :with ?e :in $p :where [$p ?e :num/x ?x]])

(def ^:private all
  '[:find (sum ?x) (avg ?x) (min ?x) (max ?x) :with ?e :in $p :where
    [$p ?e :num/x ?x]])

;; The nonnegative predicate lets a provider prove integer sums safe.
(def ^:private exact
  '[:find (sum ?x) (min ?x) (max ?x) :with ?e :in $p :where
    [$p ?e :num/x ?x] [(>= ?x 0)]])

(def ^:private exact-sum
  '[:find (sum ?x) :with ?e :in $p :where [$p ?e :num/x ?x] [(>= ?x 0)]])

(def ^:private average
  '[:find (avg ?x) :with ?e :in $p :where [$p ?e :num/x ?x]])

(defn check!
  "source-of takes a kind (:double, :float or :long) and ordered inputs and
  returns a source whose attribute :num/x reads column x of rows (id, x).
  storable? says whether the provider keeps a floating input exactly.
  delegates? says whether the provider pushes exact aggregates down.

  A query has no specified input order for tied extrema, so floating
  vectors check sum and avg, which the vectors make order-independent, and
  extrema run only over integers. Floating aggregates must stay local."
  [source-of & {:keys [storable? delegates?]
                :or   {storable? (constantly true) delegates? true}}]
  (doseq [[inputs [s a]] (:floating cases)
          [kind narrow]  [[:double identity]
                          [:float #(.floatValue ^Number %)]]
          :let           [inputs (mapv narrow inputs)]
          :when          (every? storable? inputs)]
    (testing (str kind " " inputs)
      (let [source  (source-of kind inputs)
            [rs ra] (first (d/q sum-avg source))]
        (is (not (delegated? sum-avg source)))
        (is (same? s rs))
        (is (same? a ra)))))
  (doseq [[inputs [s a lo hi]] (:long cases)]
    (testing (str "long " inputs)
      (let [source (source-of :long inputs)
            [rs ra rlo rhi] (first (d/q all source))]
        ;; avg stays local, so the whole query does.
        (is (not (delegated? all source)))
        (is (same? s rs))
        (is (same? a ra))
        (is (same? lo rlo))
        (is (same? hi rhi))
        (when (every? #(<= 0 %) inputs)
          (let [[es elo ehi] (first (d/q exact source))]
            (is (= delegates? (delegated? exact source)))
            (is (same? s es))
            (is (same? lo elo))
            (is (same? hi ehi)))))))
  ;; Overflows in every order, so delivery order cannot hide it.
  (testing "integer overflow is an arithmetic error on both paths"
    (let [source (source-of :long [Long/MAX_VALUE 1])]
      (is (= delegates? (delegated? exact-sum source)))
      (is (= :query-source/arithmetic (category #(d/q exact-sum source))))
      (is (not (delegated? average source)))
      (is (= :query-source/arithmetic (category #(d/q average source)))))))
