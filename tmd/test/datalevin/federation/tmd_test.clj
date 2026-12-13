(ns datalevin.federation.tmd-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.federation.entity-ref :as ref]
   [datalevin.federation.tmd :as tmd]
   [datalevin.federation.tmd.snapshot :as snapshot]
   [tech.v3.dataset :as ds]
   [tech.v3.datatype :as dtype])
  (:import
   [java.time Instant]
   [java.util Date]
   [org.roaringbitmap RoaringBitmap]))

(def ^:private definition
  {:source-instance-id #uuid "33dd083e-7df8-4fe5-bda1-9d8c8649e6b6"
   :relation-id :test/people
   :identity-attribute :person/id
   :key [{:column :id :type :long}]
   :attributes {:person/name {:column :name :type :string}
                :person/score {:column :score :type :double}
                :person/active {:column :active :type :boolean}}})

(defn- source
  [dataset declaration]
  (tmd/source (tmd/accept-mapping declaration)
              {:dataset dataset :compute-context-id :test/tmd}))

(defn- error-kind
  [f]
  (try (f)
       nil
       (catch clojure.lang.ExceptionInfo e ((juxt :error :phase) (ex-data e)))))

(deftest scans-typed-values-and-omits-missing-cells
  (let [provider (source (ds/->dataset {:id (int-array [1 2 3 4])
                                        :name ["Ada" "Grace" "Edsger" nil]
                                        :score [1.25 nil 3.5 nil]
                                        :active [false true nil false]})
                         definition)
        query    '{:find [?id ?active]
                   :in [$s]
                   :where [[$s ?e :person/id ?id]
                           [$s ?e :person/active ?active]]
                   :query-source {:limits {:batch-rows 1}}}]
    (is (= #{[1 false] [2 true] [4 false]} (d/q query provider)))
    (is (= #{[1 "Ada" 1.25] [3 "Edsger" 3.5]}
           (d/q '[:find ?id ?name ?score :in $s :where
                  [$s ?e :person/id ?id] [$s ?e :person/name ?name]
                  [$s ?e :person/score ?score]]
                provider)))
    (is (= #{[1] [2] [3] [4]}
           (d/q '[:find ?id :in $s :where [$s _ :person/id ?id]] provider)))))

(deftest joins-native-facts-and-compares-composite-identities
  (let [declaration (assoc definition
                           :key [{:column "tenant" :type :string}
                                 {:column :id :type :long}]
                           :attributes {:person/name {:column :name
                                                      :type :string}})
        sample      {"tenant" ["a" "b"] :id [42 42] :name ["Ada" "Grace"]}
        provider    (source (ds/->dataset sample) declaration)
        reopened    (source (ds/select-rows (ds/->dataset sample) [1 0])
                            declaration)
        conn        (d/create-conn nil
                                   {:staff/key {:db/valueType :db.type/tuple
                                                :db/tupleTypes [:db.type/string
                                                                :db.type/long]}}
                                   {:kv-opts {:inmemory? true}})]
    (try (d/transact! conn
                      [{:staff/key ["a" 42] :staff/team "Research"}
                       {:staff/key ["missing" 42] :staff/team "Other"}])
         (is (= #{["Ada" "Research"]}
                (d/q '[:find ?name ?team :in $ $s :where
                       [?staff :staff/key ?key] [?staff :staff/team ?team]
                       [$s ?e :person/id ?key] [$s ?e :person/name ?name]]
                     @conn
                     provider)))
         (let [query  '[:find ?e . :in $s ?key :where [$s ?e :person/id ?key]]
               entity (d/q query provider ["a" 42])]
           (is (= ["a" 42] (ref/key-tuple entity)))
           (is (= entity (d/q query reopened ["a" 42]))))
         (finally (d/close conn)))))

(deftest queries-read-dataset-columns-on-demand
  (let [reads       (atom 0)
        scores      (dtype/make-reader :float64
                                       3
                                       (do (swap! reads inc) (double idx)))
        dataset     (ds/new-dataset
                      [(ds/new-column :id [1 2 3])
                       (ds/new-column :score scores {} (RoaringBitmap.))])
        declaration (assoc definition
                           :attributes
                           {:person/score {:column :score :type :double}})
        _           (reset! reads 0)
        provider    (source dataset declaration)]
    (is (= #{[1] [2] [3]}
           (d/q '[:find ?id :in $s :where [$s _ :person/id ?id]] provider)))
    (is (zero? @reads))
    (is (= #{[0.0] [1.0] [2.0]}
           (d/q '{:find [?score]
                  :in [$s]
                  :where [[$s _ :person/score ?score]]
                  :query-source {:limits {:batch-rows 1}}}
                provider)))
    (is (= 3 @reads))))

(deftest dataset-scan-returns-owned-values
  (let [payload         (byte-array [1 2 3])
        dataset         (ds/new-dataset
                          [(ds/new-column :id [1])
                           (ds/new-column :payload (object-array [payload]))])
        declaration     (assoc definition
                               :attributes
                               {:person/payload {:column :payload
                                                 :type :bytes}})
        provider        (source dataset declaration)
        query           '[:find ?payload . :in $s :where
                          [$s _ :person/payload ?payload]]
        ^bytes returned (d/q query provider)]
    (is (= [1 2 3] (vec returned)))
    (aset-byte returned 0 (byte 9))
    (is (= [1 2 3] (vec payload)))
    (is (= [1 2 3] (vec (d/q query provider))))))

(deftest dataset-scan-charges-detached-vector-views
  (let [backing     (vec (range 1024))
        dataset     (ds/new-dataset [(ds/new-column :id [1 2])
                                     (ds/new-column :payload
                                                    (object-array
                                                      [(subvec backing 0 2)
                                                       (subvec backing 2 4)]))])
        declaration (assoc definition
                           :attributes
                           {:person/payload {:column :payload :type :data}})
        provider    (source dataset declaration)
        query       '{:find [?payload]
                      :in [$s]
                      :where [[$s _ :person/payload ?payload]]
                      :query-source {:limits {:batch-bytes 4096}}}]
    (is (= #{[[0 1]] [[2 3]]} (d/q query provider)))))

(deftest accepts-dataset-scalars-without-lossy-coercion
  (let [time        (Instant/parse "2026-12-08T12:30:00.123Z")
        dataset     (ds/new-dataset [(ds/new-column :id [1])
                                     (ds/new-column :wide (double-array [2.5]))
                                     (ds/new-column :narrow
                                                    (float-array [(float 1.5)]))
                                     (ds/new-column :time [time])])
        declaration (assoc definition
                           :attributes
                           {:person/wide {:column :wide :type :double}
                            :person/narrow {:column :narrow :type :float}
                            :person/time {:column :time :type :instant}})
        provider    (source dataset declaration)]
    (is (= #{[2.5 (float 1.5) (Date/from time)]}
           (d/q '[:find ?wide ?narrow ?time :in $s :where
                  [$s ?e :person/wide ?wide] [$s ?e :person/narrow ?narrow]
                  [$s ?e :person/time ?time]]
                provider)))))

(deftest rejects-invalid-keys-columns-and-values
  (let [declaration (assoc definition
                           :attributes
                           {:person/name {:column :name :type :string}})]
    (doseq [[columns phase] [[{:id [1 1] :name ["A" "B"]} :identity]
                             [{:id [1 nil] :name ["A" "B"]} :identity]
                             [{:id [1 2]} :acquisition]]]
      (testing (name phase)
        (is (= [:query-source/invalid phase]
               (error-kind #(source (ds/->dataset columns) declaration))))))
    (is (= [:query-source/invalid :mapping]
           (error-kind #(tmd/accept-mapping (assoc declaration :key [])))))
    (let [provider (source (ds/->dataset {:id [1 2] :name [10 20]})
                           declaration)]
      (is (= [:query-source/invalid :fetch]
             (error-kind #(d/q '[:find ?name :in $s :where
                                 [$s _ :person/name ?name]]
                               provider)))))
    (let [provider (source
                     (ds/->dataset {:id [1]
                                    :time [(Instant/parse
                                             "2026-12-08T00:00:00.000001Z")]})
                     (assoc declaration
                            :attributes
                            {:person/time {:column :time :type :instant}}))]
      (is (= [:query-source/invalid :fetch]
             (error-kind #(d/q '[:find ?time :in $s :where
                                 [$s _ :person/time ?time]]
                               provider)))))))

(deftest repeated-aliases-share-one-capture
  (let [declaration (assoc definition
                           :attributes
                           {:person/name {:column :name :type :string}})
        a           (source (ds/->dataset {:id [1] :name ["Ada"]}) declaration)
        b           (source (ds/->dataset {:id [1] :name ["Grace"]})
                            declaration)
        q           '[:find ?name ?other :in $a $b :where
                      [$a ?e :person/id ?id] [$a ?e :person/name ?name]
                      [$b ?u :person/id ?id] [$b ?u :person/name ?other]]]
    (is (= #{["Ada" "Ada"]} (d/q q a a)))
    (is (= :query-source/invalid (first (error-kind #(d/q q a b)))))))

(deftest empty-dataset-completes-a-scan
  (let [dataset     (ds/new-dataset [(ds/new-column :id (long-array 0))
                                     (ds/new-column :name (object-array 0))])
        declaration (assoc definition
                           :attributes
                           {:person/name {:column :name :type :string}})]
    (is (empty? (d/q '[:find ?name :in $s :where [$s _ :person/name ?name]]
                     (source dataset declaration))))))

(deftest scan-budget-covers-query-state-and-batches
  (let [n        1200
        suffix   (apply str (repeat 1024 "x"))
        dataset  (ds/->dataset {:id (long-array (range n))
                                :score (double-array (range n))
                                :note (mapv #(str % suffix) (range n))})
        provider (source dataset
                         (assoc definition
                                :attributes
                                {:person/score {:column :score :type :double}
                                 :person/note {:column :note :type :string}}))
        q        '{:find [?e]
                   :in [$s]
                   :where [[$s ?e :person/score 1199.0]]
                   :query-source {:limits {:retained-bytes 1048576
                                           :batch-rows 64
                                           :external-requests 0}}}
        explain  (d/explain {:run? true} q provider)]
    (is (= 1 (:result-rows explain)))
    (is (= n (get-in explain [:cursors 0 :metrics :read-rows])))
    (is (= :query-source/limit
           (first (error-kind #(d/q (assoc-in q
                                      [:query-source :limits :retained-bytes]
                                      4096)
                                    provider)))))))

(deftest key-lookups-read-only-the-indexed-rows
  (let [n        5000
        provider (source (ds/->dataset {:id (long-array (range n))
                                        :name (mapv #(str "p" %) (range n))})
                         (assoc definition
                                :attributes
                                {:person/name {:column :name :type :string}}))
        lookup   '[:find ?name :in $s ?id :where [$s ?e :person/id ?id]
                   [$s ?e :person/name ?name]]
        conn     (d/create-conn nil
                                {:pick/id {:db/valueType :db.type/long}}
                                {:kv-opts {:inmemory? true}})]
    (try (is (= #{["p42"]} (d/q lookup provider 42)))
         (is (empty? (d/q lookup provider n)))
         (is (every? #(<= (get-in % [:metrics :read-rows]) 1)
                     (:cursors (d/explain {:run? true} lookup provider 42))))
         (d/transact! conn (mapv #(hash-map :pick/id (* 7 %)) (range 1000)))
         (let [q       '[:find ?name :in $ $s :where [?p :pick/id ?id]
                         [$s ?e :person/id ?id] [$s ?e :person/name ?name]]
               explain (d/explain {:run? true} q @conn provider)]
           (is (= (set (for [i (range 0 n 7)] [(str "p" i)]))
                  (d/q q @conn provider)))
           (is (< (reduce +
                          (map #(get-in % [:metrics :read-rows])
                               (:cursors explain)))
                  (* 2 1000))))
         (finally (d/close conn)))))

(deftest composite-and-bytes-key-lookups
  (let [declaration (assoc definition
                           :key [{:column :tenant :type :string}
                                 {:column :id :type :long}]
                           :attributes {:person/name {:column :name
                                                      :type :string}})
        provider    (source (ds/->dataset {:tenant ["a" "b" "a"]
                                           :id [1 1 2]
                                           :name ["Ada" "Grace" "Edsger"]})
                            declaration)
        q           '[:find ?name :in $s ?key :where [$s ?e :person/id ?key]
                      [$s ?e :person/name ?name]]
        payloads    (source (ds/new-dataset
                              [(ds/new-column :id
                                              (object-array [(byte-array [1 2])
                                                             (byte-array [3])]))
                               (ds/new-column :name ["first" "second"])])
                            (assoc definition
                                   :key [{:column :id :type :bytes}]
                                   :attributes {:person/name {:column :name
                                                              :type :string}}))]
    (is (= #{["Edsger"]} (d/q q provider ["a" 2])))
    (is (empty? (d/q q provider ["b" 2])))
    (is (= #{["second"]} (d/q q payloads (byte-array [3]))))
    (is (empty? (d/q q payloads (byte-array [1]))))
    (testing "references look up their row"
      (let [entity-of '[:find ?e . :in $s ?key :where [$s ?e :person/id ?key]]
            by-ref    '[:find ?name :in $s ?e :where
                        [$s ?e :person/name ?name]]]
        (is (= #{["Edsger"]}
               (d/q by-ref provider (d/q entity-of provider ["a" 2]))))
        (is (= #{["second"]}
               (d/q by-ref
                    payloads
                    (d/q entity-of payloads (byte-array [3])))))))))

(deftest rejects-duplicate-and-unencodable-general-keys
  (let [declaration (assoc definition
                           :attributes
                           {:person/name {:column :name :type :string}})
        composite   (assoc declaration
                           :key
                           [{:column :tenant :type :string}
                            {:column :id :type :long}])]
    (doseq [[label columns decl]
            [["duplicate string" {:id ["a" "a"] :name ["A" "B"]}
              (assoc declaration :key [{:column :id :type :string}])]
             ["duplicate composite"
              {:tenant ["a" "a"] :id [1 1] :name ["A" "B"]} composite]
             ["missing composite part"
              {:tenant ["a" nil] :id [1 2] :name ["A" "B"]} composite]
             ["unpaired surrogate" {:id ["a" "\ud800"] :name ["A" "B"]}
              (assoc declaration :key [{:column :id :type :string}])]
             ["oversized key"
              {:id ["a" (apply str (repeat 1048576 "x"))] :name ["A" "B"]}
              (assoc declaration :key [{:column :id :type :string}])]]]
      (testing label
        (is (= [:query-source/invalid :identity]
               (error-kind #(source (ds/->dataset columns) decl))))))
    (testing "distinct doubles stay distinct keys"
      (let [provider (source
                       (ds/->dataset {:id [0.0 -0.0] :name ["pos" "neg"]})
                       (assoc declaration :key [{:column :id :type :double}]))]
        (is (= #{["neg"]}
               (d/q '[:find ?name :in $s ?id :where [$s ?e :person/id ?id]
                      [$s ?e :person/name ?name]]
                    provider
                    -0.0)))))))

(deftest constant-identity-lookups-respect-equivalence
  ;; Pattern constants match by equivalence; the strict identity index
  ;; would return only one of two equivalent keys, so unsafe key types
  ;; keep the scan. Bound variables stay strict.
  (let [names (fn [provider where]
                (set (map first (d/q {:find '[?name] :in '[$s]
                                      :where where}
                                     provider))))
        named {:person/name {:column :name :type :string}}
        decs  (source (ds/->dataset {:id [1.00M 1.0M] :name ["a" "b"]})
                      (assoc definition
                             :key [{:column :id :type :bigdec}]
                             :attributes named))
        dbls  (source (ds/->dataset {:id [0.0 -0.0] :name ["pos" "neg"]})
                      (assoc definition
                             :key [{:column :id :type :double}]
                             :attributes named))]
    (is (= #{"a" "b"}
           (names decs '[[$s ?e :person/id 1.0M]
                         [$s ?e :person/name ?name]])))
    (is (= #{"a" "b"}
           (names decs '[[$s ?e :person/id ?id]
                         [$s ?e :person/name ?name] [(= ?id 1.0M)]])))
    (is (= #{"b"}
           (set (map first (d/q '[:find ?name :in $s ?id :where
                                  [$s ?e :person/id ?id]
                                  [$s ?e :person/name ?name]]
                                decs 1.0M))))
        "a bound variable keeps strict query-key equality")
    (let [entity (first (first (filter #(= 1 (.scale ^java.math.BigDecimal
                                                    (second %)))
                                       (d/q '[:find ?e ?id :in $s :where
                                              [$s ?e :person/id ?id]]
                                            decs))))]
      (is (= #{"b"} (names decs [['$s entity :person/name '?name]]))
          "a constant reference denotes its exact encoded key"))
    (is (= #{"pos" "neg"}
           (names dbls '[[$s ?e :person/id 0.0]
                         [$s ?e :person/name ?name]])))
    (is (= #{"neg"}
           (set (map first (d/q '[:find ?name :in $s ?id :where
                                  [$s ?e :person/id ?id]
                                  [$s ?e :person/name ?name]]
                                dbls -0.0)))))))

(deftest repeated-identity-clauses-plan-distinct-lookups
  (let [provider (source (ds/->dataset {:id [1 2] :name ["Ada" "Grace"]})
                         (assoc definition
                                :attributes
                                {:person/name {:column :name
                                               :type :string}}))
        q        '[:find ?name :in $s ?x ?y :where
                   [$s ?e :person/id ?x] [$s ?e :person/id ?y]
                   [$s ?e :person/name ?name]]]
    (is (= #{"Ada"} (set (map first (d/q q provider 1 1)))))
    (is (empty? (d/q q provider 1 2)))))

(deftest rejects-unsigned-64-bit-longs
  (is (= [:query-source/invalid :acquisition]
         (error-kind
           #(source (ds/->dataset
                      {:id [1]
                       :score (dtype/make-container :uint64 (long-array [-1]))})
                    (assoc definition
                           :attributes
                           {:person/score {:column :score :type :long}}))))))

(deftest fuses-patterns-on-one-entity
  (let [declaration (assoc definition
                           :attributes
                           {:person/name {:column :name :type :string}
                            :person/nick {:column :nick :type :string}
                            :person/age {:column :age :type :long}})
        provider    (source (ds/->dataset {:id [1 2 3 4]
                                           :name ["Ada" "Grace" nil "Edsger"]
                                           :nick ["ada" "Grace" "x" "Edsger"]
                                           :age [36 nil 40 72]})
                            declaration)
        steps       (fn [q & args]
                      (mapcat :steps
                        (:regions
                          (apply d/explain {:run? true} q provider args))))
        two         '[:find ?n ?a :in $s :where [$s ?e :person/name ?n]
                      [$s ?e :person/age ?a]]]
    (is (= #{["Ada" 36] ["Edsger" 72]} (d/q two provider)))
    (is (= [#{0 1}] (map :covers (steps two))))
    (is (= {:rows 4.0 :confidence :high}
           (select-keys (:estimate (first (steps two))) [:rows :confidence])))
    (is (= #{["Grace"] ["Edsger"]}
           (d/q '[:find ?n :in $s :where [$s ?e :person/name ?n]
                  [$s ?e :person/nick ?n]]
                provider)))
    (is (= #{[1 "Ada"] [4 "Edsger"]}
           (d/q '[:find ?id ?n :in $s :where [$s ?e :person/id ?id]
                  [$s ?e :person/name ?n] [$s ?e :person/age _]]
                provider)))
    (is (= 9
           (count (d/q '[:find ?n ?a :in $s :where [$s _ :person/name ?n]
                         [$s _ :person/age ?a]]
                       provider))))
    (let [q '[:find ?n ?a :in $s ?id :where [$s ?e :person/id ?id]
              [$s ?e :person/name ?n] [$s ?e :person/age ?a]]]
      (is (= #{["Edsger" 72]} (d/q q provider 4)))
      (is (empty? (d/q q provider 2)))
      (is (= 1.0 (:rows (:estimate (first (steps q 4)))))))))

(deftest filters-rows-with-core-predicates
  (let [declaration (assoc definition
                           :attributes
                           {:person/name {:column :name :type :string}
                            :person/age {:column :age :type :long}
                            :person/score {:column :score :type :double}})
        provider    (source (ds/->dataset {:id [1 2 3 4 5]
                                           :name ["Ada" "Grace" "ada" "Édith"
                                                  "Alan"]
                                           :age [36 45 40 72 41]
                                           :score [1.5 ##NaN 3.0 -1.0 2.5]})
                            declaration)
        run         (fn [q & args]
                      (let [explained
                            (apply d/explain {:run? true} q provider args)]
                        {:result (apply d/q q provider args)
                         :prefilters (count (mapcat :prefilters
                                              (mapcat :steps
                                                (:regions explained))))
                         :emitted (reduce +
                                          (map #(get-in % [:metrics :rows])
                                               (:cursors explained)))}))]
    (testing "comparisons, in either argument order"
      (is (= {:result #{["Grace"] ["Édith"]} :prefilters 1 :emitted 2}
             (run '[:find ?n :in $s :where [$s ?e :person/name ?n]
                    [$s ?e :person/age ?a] [(> ?a 41)]])))
      (is (= {:result #{["Grace"] ["Édith"]} :prefilters 1 :emitted 2}
             (run '[:find ?n :in $s :where [$s ?e :person/name ?n]
                    [$s ?e :person/age ?a] [(< 41 ?a)]]))))
    (testing "two projected values, strings, like, in and a NaN cell"
      (is (= #{["Ada"] ["Alan"]}
             (:result (run '[:find ?n :in $s :where [$s ?e :person/name ?n]
                             [$s ?e :person/score ?s]
                             [(> ?s 1.0)] [(< ?n "B")]]))))
      (is (= {:result #{["Ada"] ["Alan"]} :prefilters 1 :emitted 2}
             (run '[:find ?n :in $s :where [$s ?e :person/name ?n]
                    [(like ?n "A%")]])))
      (is (= {:result #{["ada"] ["Édith"]} :prefilters 2 :emitted 2}
             (run '[:find ?n :in $s :where [$s ?e :person/name ?n]
                    [(not-like ?n "A%")] [(not= ?n "Grace")]])))
      (is (= #{[1] [5]}
             (:result (run '[:find ?id :in $s :where [$s ?e :person/id ?id]
                             [(in ?id [1 5 9])]]))))
      ;; tech.ml.dataset records a NaN double as missing, so Grace has no
      ;; score fact for any predicate to see.
      (is (= {:result #{} :prefilters 1 :emitted 0}
             (run '[:find ?n :in $s :where [$s ?e :person/name ?n]
                    [$s ?e :person/score ?s] [(not= ?s ?s)]])))
      (is (= #{["Ada"] ["ada"] ["Édith"] ["Alan"]}
             (:result (run '[:find ?n :in $s :where [$s ?e :person/name ?n]
                             [$s ?e :person/score ?s]
                             [(not= ?s ##NaN)]]))))
      (is (= #{["Ada"] ["Grace"] ["ada"] ["Alan"]}
             (:result (run '[:find ?n :in $s :where [$s ?e :person/name ?n]
                             [$s ?e :person/age ?a]
                             [(< ?a ?b)] [(ground 50) ?b]])))))
    (testing "a predicate core rejects still reaches core"
      (is (thrown? Exception
                   (d/q '[:find ?n :in $s :where [$s ?e :person/name ?n]
                          [(in ?n "Ada")]]
                        provider))))))

(deftest scans-stop-at-the-query-deadline
  (let [n        200000
        provider (source (ds/->dataset {:id (long-array (range n))
                                        :name (mapv #(str "n" %) (range n))})
                         (assoc definition
                                :attributes
                                {:person/name {:column :name :type :string}}))
        query    '{:find [?e ?n]
                   :in [$s]
                   :where [[$s ?e :person/name ?n]]
                   :timeout 5}]
    (is (= :query/timeout
           (try (d/q query provider)
                nil
                (catch clojure.lang.ExceptionInfo e (:error (ex-data e))))))))

(deftest value-indexes-find-every-row-of-a-value
  (let [n           3000
        declaration (assoc definition
                           :attributes
                           {:person/team {:column :team :type :long}
                            :person/tag {:column :tag :type :keyword}
                            :person/city {:column :city :type :string}
                            :person/score {:column :score :type :double}})
        data        {:id (long-array (range n))
                     :team (mapv #(when-not (zero? (mod % 11)) (mod % 30))
                                 (range n))
                     :tag (mapv #(keyword (str "t" (mod % 7))) (range n))
                     :city (mapv #(nth ["Oslo" "oslo" "Øslo" nil] (mod % 4))
                                 (range n))
                     :score (mapv #(double (mod % 5)) (range n))}
        provider    (source (ds/->dataset data) declaration)
        ;; The ids of rows satisfying pred, computed from the source data.
        expected    (fn [pred] (set (for [i (range n) :when (pred i)] [i])))
        explained   (fn [q & args]
                      (apply d/explain {:run? true} q provider args))
        kinds       (fn [e]
                      (map #(get-in % [:access :kind])
                           (mapcat :steps (:regions e))))
        read-rows   (fn [e]
                      (reduce +
                              (map #(get-in % [:metrics :read-rows])
                                   (:cursors e))))
        team?       #(and (not (zero? (mod % 11)))
                          (= 7 (mod % 30)))]
    (testing "a constant reads only its rows, and a missing cell is no fact"
      (let [q '[:find ?id :in $s :where [$s ?e :person/team 7]
                [$s ?e :person/id ?id]]
            e (explained q)]
        (is (= (expected team?) (d/q q provider)))
        (is (= [:value-lookup] (kinds e)))
        (is (= (count (expected team?)) (read-rows e)))))
    (testing "keyword and string values use query-key equality"
      (is (= (expected #(= 3 (mod % 7)))
             (d/q '[:find ?id :in $s :where [$s ?e :person/tag :t3]
                    [$s ?e :person/id ?id]]
                  provider)))
      (is (= (expected #(= 1 (mod % 4)))
             (d/q '[:find ?id :in $s :where [$s ?e :person/city "oslo"]
                    [$s ?e :person/id ?id]]
                  provider))))
    (testing "a value of another type, and floating columns, keep the scan"
      (is (empty? (d/q '[:find ?id :in $s :where [$s ?e :person/team "7"]
                         [$s ?e :person/id ?id]]
                       provider)))
      (is (not-any? #{:value-lookup}
                    (kinds (explained '[:find ?id :in $s :where
                                        [$s ?e :person/score 2.0]
                                        [$s ?e :person/id ?id]])))))
    (testing "native keys drive dependent index lookups"
      (let [conn (d/create-conn nil
                                {:pick/team {:db/valueType :db.type/long}}
                                {:kv-opts {:inmemory? true}})]
        (try (d/transact! conn [{:pick/team 7} {:pick/team 8} {:pick/team 99}])
             (let [q    '[:find ?id :in $ $s :where [?p :pick/team ?t]
                          [$s ?e :person/team ?t] [$s ?e :person/id ?id]]
                   e    (d/explain {:run? true} q @conn provider)
                   both #(and (not (zero? (mod % 11)))
                              (#{7 8} (mod % 30)))]
               (is (= (expected both) (d/q q @conn provider)))
               (is (= (count (expected both)) (read-rows e))))
             (finally (d/close conn)))))))

(deftest cancelled-index-builds-are-not-kept
  (let [n        400000
        provider (source (ds/->dataset {:id (long-array (range n))
                                        :team (long-array (map #(mod % 1000)
                                                               (range n)))})
                         (assoc definition
                                :attributes
                                {:person/team {:column :team :type :long}}))
        q        '{:find [?id]
                   :in [$s]
                   :where [[$s ?e :person/team 7] [$s ?e :person/id ?id]]}]
    (is (= :query/timeout
           (try (d/q (assoc q :timeout 1) provider)
                nil
                (catch clojure.lang.ExceptionInfo e (:error (ex-data e))))))
    (is (= 400 (count (d/q q provider))))))

(deftest index-builds-charge-incrementally-and-publish-on-success
  (let [accepted (tmd/accept-mapping
                   (assoc definition
                          :attributes
                          {:person/tag {:column :tag :type :string}}))
        data     (snapshot/capture!
                   (ds/->dataset {:id (long-array (range 200))
                                  :tag (mapv #(str "tag-" %)
                                             (range 200))})
                   accepted)
        index!   (:index! data)
        fail!    (fn [_] (throw (ex-info "over budget"
                                         {:error :query-source/limit
                                          :phase :open})))
        charges  (atom [])
        charge!  (fn [bytes] (swap! charges conj bytes) :token)]
    (is (thrown? clojure.lang.ExceptionInfo
                 (index! :person/tag (fn []) fail!)))
    (let [index (index! :person/tag (fn []) charge!)]
      (is (<= (:bytes index) (reduce + @charges)
              (+ (:bytes index) 262144))
          "chunked reservations cover the index estimate")
      (is (every? #(= 262144 %) @charges)
          "capacity is reserved in chunks, not per key")
      (is (= 1 (count @charges)) "one token covers the whole small index")
      (is (identical? index (index! :person/tag (fn []) fail!)))
      (is (= [262144] @charges)
          "a cached index is not charged again to build")
      (is (true? ((:forget-index! data) :person/tag index)))
      (is (nil? ((:forget-index! data) :person/tag index)))
      (let [rebuilt (index! :person/tag (fn []) charge!)]
        (is (not (identical? index rebuilt)))
        (is (< (:bytes index) (reduce + @charges))
            "an evicted index rebuilds (and charges) again")))
    (let [big  (snapshot/capture!
                 (ds/->dataset {:id (long-array (range 4))
                                :tag (mapv #(str (apply str
                                                        (repeat 5000 "x"))
                                                  %)
                                           (range 4))})
                 accepted)
          seen (atom [])]
      ((:index! big) :person/tag (fn [])
       (fn [b] (swap! seen conj b) :token))
      (is (= [262144] @seen)
          "one capacity chunk covers the large keys before retention"))))

(deftest index-builds-respect-the-retained-bytes-budget
  ;; A secondary index larger than the budget is charged while it
  ;; builds and never published: a selective constant query falls back
  ;; to a scan instead of failing, and a later query with room builds
  ;; and uses the index.
  (let [n        20000
        provider (source (ds/->dataset {:id (long-array (range n))
                                        :tag (mapv #(str "tag-" %)
                                                   (range n))})
                         (assoc definition
                                :attributes
                                {:person/tag {:column :tag
                                              :type :string}}))
        q        '{:find [?id]
                   :in [$s]
                   :where [[$s ?e :person/tag "tag-42"]
                           [$s ?e :person/id ?id]]}
        tight    (assoc q :query-source
                        {:limits {:retained-bytes 2097152}})
        roomy    (assoc q :query-source
                        {:limits {:retained-bytes 67108864}})
        read-rows (fn [query]
                    (reduce +
                            (map #(get-in % [:metrics :read-rows])
                                 (:cursors (d/explain {:run? true}
                                                      query
                                                      provider)))))]
    (is (= #{[42]} (set (d/q tight provider))))
    (is (= n (read-rows tight)) "the tight query scans instead of failing")
    (let [conn      (d/create-conn nil
                              {:pick/tag {:db/valueType :db.type/string}}
                              {:kv-opts {:inmemory? true}})
          dependent '{:find [?id]
                      :in [$ $s]
                      :where [[?p :pick/tag ?tag]
                              [$s ?e :person/tag ?tag]
                              [$s ?e :person/id ?id]]
                      :query-source {:limits
                                     {:retained-bytes 2097152}}}]
      (try (d/transact! conn [{:pick/tag "tag-42"}])
           (is (= [:query-source/limit :open]
                  (error-kind #(d/q dependent @conn provider))))
           (finally (d/close conn))))
    (is (= #{[42]} (set (d/q tight provider)))
        "the aborted builds cached nothing to fail on again")
    (is (= #{[42]} (set (d/q roomy provider))))
    (is (= 1 (read-rows roomy)) "with room the index is built and used")
    (is (= #{[42]} (set (d/q tight provider)))
        "a cached index over the budget falls back to a scan too")
    (is (= n (read-rows tight)))
    (let [mid (assoc q :query-source
                     {:limits {:retained-bytes 5200000}})]
      (is (= #{[42]} (set (d/q mid provider)))
          "admission leaves room for a fetch window or falls back"))))
