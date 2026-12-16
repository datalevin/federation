(ns datalevin.federation.postgres-integration-test
  (:require
   [clojure.string :as str]
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.federation.entity-ref :as ref]
   [datalevin.federation.file :as file]
   [datalevin.federation.install :as install]
   [datalevin.federation.mapping :as mapping]
   [datalevin.federation.postgres :as pg]
   [datalevin.federation.postgres.jdbc :as jdbc]
   [datalevin.federation.postgres.plan :as plan]
   [datalevin.federation.postgres.statistics :as statistics]
   [datalevin.federation.postgres-test :as unit]
   [datalevin.federation.numeric-aggregates :as numeric]
   [datalevin.query.source :as spi]
   [datalevin.query.source.batch :as batch]
   [datalevin.query.source.conformance :as conformance]
   [datalevin.query.source.control :as control]
   [datalevin.util :as u])
  (:import
   [java.lang.reflect Proxy InvocationHandler InvocationTargetException Method]
   [java.sql Connection DriverManager]
   [java.time Instant LocalDateTime]
   [java.util UUID]
   [java.util.concurrent ArrayBlockingQueue CountDownLatch TimeUnit]
   [javax.sql DataSource ConnectionEventListener]
   [org.postgresql.ds PGConnectionPoolDataSource]
   [datalevin.utl QueryKey]))

(def ^:dynamic *db* nil)
(def ^:dynamic *schema* nil)
(def ^:dynamic *profile* nil)
(def ^:dynamic *accepted* nil)

(defn sql!
  [sql]
  (with-open [stmt (.createStatement ^Connection *db*)] (.execute stmt sql)))
(defn table [name] (jdbc/relation [*schema* name]))
(defn error [f] (try (f) nil (catch clojure.lang.ExceptionInfo e (ex-data e))))
(defn category [f] (:error (error f)))
(defn source
  ([] (source {}))
  ([options] (pg/source *accepted* (merge *profile* options))))

(def records
  [{:order/id 1
    :order/title "Alpha"
    :order/status "paid"
    :order/amount 10.2500M
    :order/owner 7
    :order/stamp (Instant/parse "2026-10-20T12:34:56.123456Z")}
   {:order/id 2
    :order/title "βeta"
    :order/status "paid"
    :order/owner 8
    :order/note "present"}
   {:order/id 3
    :order/title "x'; DROP TABLE orders; --"
    :order/status "held"
    :order/amount 30.0000M}
   {:order/id 4
    :order/status "paid"
    :order/amount 10.2500M
    :order/owner 7
    :order/note "present"}])

(defn eager
  []
  (vec (mapcat #(mapping/project-facts (mapping/compile-logical-mapping
                                         *accepted*)
                                       [(:order/id %)]
                                       (dissoc % :order/id))
         records)))

(defn with-database
  [f]
  (let [url (or (System/getenv "POSTGRES_TEST_URL")
                (throw
                  (ex-info
                    "Set POSTGRES_TEST_URL to a disposable PostgreSQL database"
                    {})))
        schema (str "federation_" (.replace (str (UUID/randomUUID)) "-" ""))
        profile
        {:jdbc-url url :compute-context-id :tests/postgres :fetch-size 2}]
    (with-open [conn (DriverManager/getConnection url)]
      (binding [*db*      conn
                *schema*  schema
                *profile* profile]
        (sql! (str "CREATE SCHEMA " (jdbc/identifier schema)))
        (try
          (sql!
            (str
              "CREATE TABLE " (table "orders")
              (str " (id bigint PRIMARY KEY, title text, status text, amount "
                   "numeric(18,4), ")
              "owner bigint, note text, stamp timestamptz, unsupported jsonb)"))
          (sql!
            (str
              "INSERT INTO "
              (table "orders")
              " (id,title,status,amount,owner,note,stamp) VALUES "
              "(1,'Alpha','paid',10.25,7,NULL,'2026-10-20 12:34:56.123456+00'),"
              "(2,'βeta','paid',NULL,8,'present',NULL),"
              "(3,'x''; DROP TABLE orders; --','held',30,NULL,NULL,NULL),"
              "(4,NULL,'paid',10.25,7,'present',NULL)"))
          (let [catalog  (pg/discover profile [schema "orders"])
                accepted (pg/accept-mapping catalog
                                            {:source-instance-id unit/source-id
                                             :relation-id :sales/orders
                                             :identity-attribute :order/id
                                             :attributes {:order/title "title"
                                                          :order/status "status"
                                                          :order/amount "amount"
                                                          :order/owner "owner"
                                                          :order/note "note"
                                                          :order/stamp
                                                          "stamp"}})]
            (binding [*accepted* accepted] (f)))
          (finally (sql! (str "DROP SCHEMA "
                              (jdbc/identifier schema)
                              " CASCADE"))))))))

(use-fixtures :each with-database)

(defn query
  [find where]
  {:find find
   :in '[$p]
   :where where
   :timeout 10000
   :query-source {:limits {:batch-rows 1 :binding-rows 1}}})

(defn read-rows
  [explanation]
  (reduce + (map #(get-in % [:metrics :read-rows]) (:cursors explanation))))
(defn relational-plan?
  [explanation]
  (some #(= :relational-v1 (:policy %)) (:regions explanation)))

(defn delegated-window
  [explanation]
  (some :result-window (:regions explanation)))

(deftest
  whole-query-policy-expands-large-text-joins-and-honors-source-boundaries
  (let [symbols (mapv #(symbol (str "$p" %)) (range 9))
        q       {:find '[(min ?title)]
                 :in symbols
                 :where (conj (mapv #(vector % '?e :order/title '?title)
                                    symbols)
                              '[(like ?title "A%")])
                 :query-source {:native-extrema {'?title {:source '$p0
                                                          :attribute
                                                          :order/title}}}}]
    (doseq [mode [:auto :sql :dependent]
            :let [provider  (source {:whole-query-mode mode})
                  providers (repeat 9 provider)
                  explained (apply d/explain {:run? true} q providers)]]
      (is (= (not= :dependent mode) (boolean (relational-plan? explained))))
      (is (= #{["Alpha"]} (set (apply d/q q providers))))
      (is (zero? (:live-sessions (pg/statistics provider)))))
    (let [a (source {:whole-query-mode :sql})
          b (source {:whole-query-mode :sql
                     :compute-context-id :tests/another-context})
          q '{:find [(count ?title)]
              :in [$a $b]
              :where [[$a ?e :order/title ?title] [$b ?e :order/title ?title]]}]
      (is (= #{[3]} (set (d/q q a b))))
      (is (not (relational-plan? (d/explain {:run? false} q a b)))))
    (let [provider (source {:whole-query-mode :sql})
          q        '[:find ?same :in $p :where [$p ?e :order/title ?title]
                     [(identity ?title) ?same]]]
      (is (= #{["Alpha"] ["βeta"] ["x'; DROP TABLE orders; --"]}
             (set (d/q q provider))))
      ;; The pattern runs as SQL; the function runs locally on its rows.
      (is (relational-plan? (d/explain {:run? false} q provider))))))

(deftest direct-extrema-and-mixed-reducers-preserve-join-witness-semantics
  (sql! (str "CREATE TABLE "
             (table "duplicate_inputs")
             " (id bigint PRIMARY KEY,g bigint,n bigint)"))
  (sql! (str "INSERT INTO "
             (table "duplicate_inputs")
             " VALUES (1,1,10),(2,1,10),(3,1,20),(4,1,NULL)"))
  (let [accepted (pg/accept-mapping (pg/discover *profile*
                                                 [*schema* "duplicate_inputs"])
                                    {:source-instance-id unit/source-id
                                     :relation-id :test/duplicates
                                     :identity-attribute :dup/id
                                     :attributes {:dup/g "g" :dup/n "n"}})
        p        (pg/source accepted *profile*)
        base     '{:in [$a $b]
                   :where [[$a ?a :dup/g ?g] [$a ?a :dup/n ?n]
                           [$b ?b :dup/g ?g]]}]
    (doseq [with [[] '[?b] '[?a ?b]]
            :let [q (assoc base :with with :find '[(min ?n) (max ?n)])]]
      (is (= #{[10 20]} (set (d/q q p p))))
      (is (relational-plan? (d/explain {:run? false} q p p))))
    (doseq [[with n] [[[] 2] ['[?b] 8] ['[?a ?b] 12]]
            :let     [q (assoc base
                               :with with
                               :find '[(min ?n) (max ?n) (count ?n)])]]
      (is (= #{[10 20 n]} (set (d/q q p p))))
      (is (relational-plan? (d/explain {:run? false} q p p))))))

(deftest
  explicit-native-text-extrema-compose-bounded-groups-in-the-column-collation
  (sql! (str "CREATE TABLE "
             (table "native_extrema")
             " (id bigint PRIMARY KEY, g bigint, v text COLLATE \"C\")"))
  (sql! (str "INSERT INTO "
             (table "native_extrema")
             " SELECT i,0,'text-'||i FROM generate_series(1,600) i"))
  (sql! (str "INSERT INTO "
             (table "native_extrema")
             " VALUES (601,1,'\uE000'),(602,1,'"
             (String. (Character/toChars 0x10000))
             "')"))
  (let [accepted (pg/accept-mapping
                   (pg/discover *profile* [*schema* "native_extrema"])
                   {:source-instance-id unit/source-id
                    :relation-id :test/native-extrema
                    :identity-attribute :extrema/id
                    :attributes {:extrema/g "g" :extrema/v "v"}})
        provider (pg/source accepted (assoc *profile* :fetch-size 64))
        q        '{:find [?g (min ?v) (max ?v)]
                   :in [$p]
                   :where [[$p ?e :extrema/g ?g] [$p ?e :extrema/v ?v]]
                   :query-source {:native-extrema {?v {:source $p
                                                       :attribute :extrema/v}}
                                  :limits {:binding-rows 8}}}
        expected (with-open [stmt (.createStatement ^Connection *db*)
                             rs   (.executeQuery
                                    stmt
                                    (str "SELECT g,min(v),max(v) FROM "
                                         (table "native_extrema")
                                         " GROUP BY g"))]
                   (loop [out #{}]
                     (if (.next rs)
                       (recur (conj out
                                    [(.getLong rs 1) (.getString rs 2)
                                     (.getString rs 3)]))
                       out)))]
    (is (= expected (set (d/q q provider))))
    (is (not= expected
              (set (d/q (update q :query-source dissoc :native-extrema)
                        provider))))
    (is (zero? (:live-sessions (pg/statistics provider))))
    (doseq [spec ['{?v {:source $missing :attribute :extrema/v}}
                  '{?v {:source $p :attribute :extrema/g}}
                  '{?unused {:source $p :attribute :extrema/v}}]]
      (is (#{:query-source/invalid :query-source/unsupported}
           (category #(d/q (assoc-in q [:query-source :native-extrema] spec)
                           provider))))
      (is (zero? (:live-sessions (pg/statistics provider)))))
    (let [plan (d/explain {:run? false} q provider)]
      (is (empty? (:cursors plan))))))

(deftest local-expressions-fall-back-from-sql-delegation
  (let [queries
        ['[:find ?id ?adjusted :in $p :where
           [(+ ?amount 1M) ?adjusted] [$p ?e :order/id ?id]
           [$p ?e :order/amount ?amount]]
         '[:find (sum ?adjusted) :with ?e :in $p :where
           [$p ?e :order/amount ?amount] [(* ?amount 2M) ?adjusted]]
         '[:find ?id :in $p :where
           [$p ?e :order/id ?id] [$p ?e :order/title ?title]
           [(like ?title "A%")]]
         '[:find ?id ?matches :in $p :where
           [$p ?e :order/id ?id] [$p ?e :order/title ?title]
           [(not-like ?title "%a") ?matches]]
         '[:find ?id :in $p :where
           [$p ?e :order/id ?id] [$p ?e :order/status ?status]
           [(in ?status ["paid" "held"])]]
         '[:find ?id :in $p :where
           [$p ?e :order/id ?id] [$p ?e :order/amount ?amount]
           [(in ?amount [10.2500M])]]
         '[:find ?id :in $p :where
           [$p ?e :order/id ?id] [$p ?e :order/amount ?amount]
           [(in ?amount [10.25M])]]
         '[:find ?id :in $p :where
           [$p ?e :order/id ?id] [$p ?e :order/status ?status]
           [(not-in ?status #{"held"})]]]]
    (doseq [fusion?     [true false]
            relational? [true false]
            :let        [provider (source {:fusion? fusion?
                                           :relational? relational?})]
            q           queries]
      (is (= (d/q q (eager)) (d/q q provider))
          (pr-str [fusion? relational? q])))
    (let [provider  (source)
          explained (d/explain {:run? true} (first queries) provider)]
      ;; Its patterns run as SQL; the local expression runs on their rows.
      (is (relational-plan? explained))
      (is (zero? (:live-sessions (pg/statistics provider)))))))

(deftest local-expressions-compose-with-native-joins-and-input-collections
  (let [q      '[:find ?label ?adjusted :in $native $p ?allowed
                 :where [$native ?customer :customer/id ?owner]
                 [$native ?customer :customer/label ?label]
                 [$p ?e :order/owner ?owner] [$p ?e :order/status ?status]
                 [(in ?status ?allowed)]
                 [$p ?e :order/amount ?amount] [(+ ?amount 1M) ?adjusted]]
        native [[1 :customer/id 7] [1 :customer/label "selected"]
                [2 :customer/id 8] [2 :customer/label "other"]]
        conn   (d/create-conn nil
                              {:customer/id {:db/valueType :db.type/long}
                               :customer/label {:db/valueType :db.type/string}}
                              {:kv-opts {:inmemory? true}
                               :background-sampling? false})]
    (try
      (d/transact!
        conn
        [[:db/add 1 :customer/id 7] [:db/add 1 :customer/label "selected"]
         [:db/add 2 :customer/id 8] [:db/add 2 :customer/label "other"]])
      (doseq [provider [(source) (source {:fusion? false :relational? false})]]
        (is (= (d/q q native (eager) ["paid"]) (d/q q @conn provider ["paid"])))
        (is (zero? (:live-sessions (pg/statistics provider)))))
      (finally (d/close conn)))))

(deftest failed-local-expressions-release-postgres-session-and-workspace
  (doseq [expression '[(/ ?amount 0M) (+ ?amount 1E-10000000M)]
          :let       [provider (source)
                      q        {:find '[?adjusted]
                                :in '[$p]
                                :where [['$p '_ :order/amount '?amount]
                                        [expression '?adjusted]]
                                :query-source {:limits {:retained-bytes
                                                        (* 16 1024 1024)}}}
                      failure  (error #(d/q q provider))]]
    (is (= (if (= '/ (first expression))
             :query-source/arithmetic
             :query-source/limit)
           (:error failure)))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest sql-windows-follow-find-distinctness-with-and-grouping
  (sql! (str "CREATE TABLE "
             (table "window_groups")
             " (id bigint PRIMARY KEY, g bigint, v numeric, flag boolean)"))
  (sql! (str "INSERT INTO " (table "window_groups")
             " VALUES (1,1,1.0,false),(2,1,1.00,false),"
             "(3,2,1.0,true),(4,2,2.0,true),(5,3,3.0,false)"))
  (let [accepted (pg/accept-mapping
                   (pg/discover *profile* [*schema* "window_groups"])
                   {:source-instance-id unit/source-id
                    :relation-id :test/window-groups
                    :identity-attribute :row/id
                    :attributes
                    {:row/group "g" :row/value "v" :row/flag "flag"}})
        provider (pg/source accepted *profile*)
        compiled (mapping/compile-logical-mapping accepted)
        facts    (vec (mapcat (fn [[id group v flag]]
                                (mapping/project-facts compiled
                                                       [id]
                                                       {:row/group group
                                                        :row/value v
                                                        :row/flag flag}))
                        [[1 1 1.0M false] [2 1 1.00M false] [3 2 1.0M true]
                         [4 2 2.0M true] [5 3 3.0M false]]))
        queries  [{:find '[?v]
                   :with '[?e]
                   :in '[$p]
                   :order-by '[[?v :asc]]
                   :limit 2
                   :where '[[$p ?e :row/value ?v]]}
                  {:find '[?g (count ?e)]
                   :with '[?v]
                   :in '[$p]
                   :order-by '[[1 :desc ?g :asc]]
                   :limit 2
                   :offset 1
                   :where '[[$p ?e :row/group ?g] [$p ?e :row/value ?v]]}
                  {:find '[?g (sum ?v)]
                   :with '[?e]
                   :in '[$p]
                   :order-by '[[1 :desc ?g :asc]]
                   :limit 2
                   :where '[[$p ?e :row/group ?g] [$p ?e :row/value ?v]]}
                  {:find '[?flag]
                   :with '[?e]
                   :in '[$p]
                   :order-by '[[?flag :desc]]
                   :limit 1
                   :where '[[$p ?e :row/flag ?flag]]}]]
    (doseq [query queries]
      (let [expected  (d/q query facts)
            actual    (d/q query provider)
            explained (d/explain {:run? true} query provider)]
        (is (= (count expected) (count actual)))
        (is (every? (fn [row] (some #(QueryKey/equals row %) actual)) expected))
        (is (some? (delegated-window explained)))
        (is (<= (read-rows explained) (:limit query)))))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest sql-windows-preserve-failures-outside-the-selected-result
  (sql! (str "CREATE TABLE "
             (table "invalid_window")
             " (id bigint PRIMARY KEY, title text, n numeric)"))
  (sql! (str "INSERT INTO "
             (table "invalid_window")
             " VALUES (1,'small',1),(2,repeat('x',20000),'NaN')"))
  (let [accepted (pg/accept-mapping
                   (pg/discover *profile* [*schema* "invalid_window"])
                   {:source-instance-id unit/source-id
                    :relation-id :test/invalid-window
                    :identity-attribute :row/id
                    :attributes {:row/title "title" :row/n "n"}})
        provider (pg/source accepted *profile*)]
    (doseq [offset [0 99999]]
      (is (= :query-source/limit
             (category #(d/q {:find '[?id ?title]
                              :in '[$p]
                              :order-by '[[?id :asc]]
                              :limit 1
                              :offset offset
                              :where '[[$p ?e :row/id ?id]
                                       [$p ?e :row/title ?title]]}
                             provider))))
      (is (= :query-source/invalid
             (category #(d/q {:find '[?id]
                              :in '[$p]
                              :order-by '[[?id :asc]]
                              :limit 1
                              :offset offset
                              :where '[[$p ?e :row/id ?id] [$p ?e :row/n ?n]]}
                             provider)))))
    (is (zero? (:live-sessions (pg/statistics provider)))))
  (sql! (str "CREATE TABLE "
             (table "overflow_window")
             " (id bigint PRIMARY KEY, g bigint, v bigint)"))
  (sql! (str "INSERT INTO "
             (table "overflow_window")
             " VALUES (1,1,1),(2,2,9223372036854775807),(3,2,1)"))
  (let [accepted (pg/accept-mapping
                   (pg/discover *profile* [*schema* "overflow_window"])
                   {:source-instance-id unit/source-id
                    :relation-id :test/overflow-window
                    :identity-attribute :row/id
                    :attributes {:row/group "g" :row/value "v"}})
        provider (pg/source accepted *profile*)]
    (is (= :query-source/arithmetic
           (category #(d/q {:find '[?g (sum ?v)]
                            :with '[?e]
                            :in '[$p]
                            :order-by '[[?g :asc]]
                            :limit 1
                            :where '[[$p ?e :row/group ?g] [$p ?e :row/value ?v]
                                     [(>= ?v 0)]]}
                           provider))))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest latest-orders-delegate-distinct-sort-and-final-window
  (sql! (str "CREATE TABLE "
             (table "latest")
             " (id bigint PRIMARY KEY, stamp timestamptz, title text)"))
  (sql!
    (str
      "INSERT INTO "
      (table "latest")
      (str " SELECT i,TIMESTAMPTZ '2026-01-01 00:00:00+00'+i*INTERVAL '1 "
           "second',repeat('x',128) FROM generate_series(1,50000) i")))
  (let [accepted  (pg/accept-mapping (pg/discover *profile* [*schema* "latest"])
                                     {:source-instance-id unit/source-id
                                      :relation-id :test/latest
                                      :identity-attribute :row/id
                                      :attributes {:row/stamp "stamp"
                                                   :row/title "title"}})
        provider  (pg/source accepted (dissoc *profile* :fetch-size))
        query     {:find '[?id ?stamp ?title]
                   :in '[$p]
                   :order-by '[[?stamp :desc ?id :desc]]
                   :limit 20
                   :where '[[$p ?e :row/id ?id] [$p ?e :row/stamp ?stamp]
                            [$p ?e :row/title ?title]]
                   :query-source {:limits {:retained-bytes (* 16 1024 1024)
                                           :batch-rows 5}}}
        explained (d/explain {:run? true} query provider)]
    (is (= 20 (:result-rows explained)))
    (is (= 20 (:limit (delegated-window explained))))
    (is (= 20 (read-rows explained)))
    (is (= (vec (range 50000 49980 -1)) (mapv first (d/q query provider))))
    (let [dynamic   (assoc query
                           :in '[$p ?size ?skip]
                           :limit '?size
                           :offset '?skip)
          explained (d/explain {:run? true} dynamic provider 20 10)]
      (is (= 10 (:offset (delegated-window explained))))
      (is (= 20 (read-rows explained)))
      (is (= (vec (range 49990 49970 -1))
             (mapv first (d/q dynamic provider 20 10)))))
    (is (empty? (d/q (assoc query :offset 999999) provider)))
    (let [plan (d/explain {:run? false} query provider)]
      (is (some? (delegated-window plan)))
      (is (empty? (:cursors plan))))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest unsupported-sql-order-uses-bounded-core-top-k
  (sql! (str "CREATE TABLE "
             (table "unicode_window")
             " (id bigint PRIMARY KEY, title text)"))
  (sql!
    (str
      "INSERT INTO "
      (table "unicode_window")
      (str " SELECT i,(CASE WHEN i%2=1 THEN chr(65536) ELSE chr(57344) "
           "END)||lpad(i::text,5,'0') FROM generate_series(1,20000) i")))
  (let [accepted  (pg/accept-mapping (pg/discover *profile*
                                                  [*schema* "unicode_window"])
                                     {:source-instance-id unit/source-id
                                      :relation-id :test/unicode-window
                                      :identity-attribute :row/id
                                      :attributes {:row/title "title"}})
        provider  (pg/source
                    accepted
                    (assoc (dissoc *profile* :fetch-size) :max-row-bytes 128))
        query     {:find '[?id ?title]
                   :in '[$p]
                   :order-by '[[?title :asc ?id :asc]]
                   :limit 20
                   :where '[[$p ?e :row/id ?id] [$p ?e :row/title ?title]]
                   :query-source {:limits {:retained-bytes (* 16 1024 1024)
                                           :batch-rows 16}}}
        explained (d/explain {:run? true} query provider)]
    ;; UTF-16 ordering puts supplementary characters before U+E000.
    ;; PostgreSQL
    ;; C collation orders their UTF-8 encodings the other way around.
    (is (nil? (delegated-window explained)))
    (is (= 20000 (read-rows explained)))
    (is (= 20 (:result-rows explained)))
    (is (= (vec (range 1 40 2)) (mapv first (d/q query provider))))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest decimal-and-temporal-filters-reduce-transfer-in-ordinary-queries
  (sql! (str
          "CREATE TABLE "
          (table "filtered")
          " (id bigint PRIMARY KEY, amount numeric(18,4), stamp timestamptz)"))
  (sql!
    (str
      "INSERT INTO " (table "filtered")
      (str " SELECT i,i::numeric/10,timestamptz '2026-01-01 00:00:00+00' + i * "
           "interval '1 microsecond'")
      " FROM generate_series(1,1000) i"))
  (let [accepted (pg/accept-mapping
                   (pg/discover *profile* [*schema* "filtered"])
                   {:source-instance-id unit/source-id
                    :relation-id :test/filtered
                    :identity-attribute :row/id
                    :attributes {:row/amount "amount" :row/stamp "stamp"}})
        compiled (mapping/compile-logical-mapping accepted)
        base     (Instant/parse "2026-01-01T00:00:00Z")
        facts    (vec (mapcat #(mapping/project-facts
                                 compiled
                                 [%]
                                 {:row/amount
                                  (.setScale (.divide (bigdec %) 10M) 4)

                                  :row/stamp (.plusNanos base (* 1000 %))})
                        (range 1 1001)))
        provider (pg/source accepted (dissoc *profile* :fetch-size))
        upper    (.plusNanos base 10500)
        lower    (.plusNanos base 990500)
        cases    [[:row/id :> 990 10] [:row/amount :> 99M 10]
                  [:row/stamp :> lower 10] [:row/stamp :>= lower 10]
                  [:row/stamp :< upper 10] [:row/stamp :<= upper 10]
                  [:row/stamp := upper 0]]]
    (doseq [[attribute operator cutoff n] cases
            reverse? [false true]]
      (let [symbol     ({:> '> :>= '>= :< '< :<= '<= := '=} operator)
            predicate  (if reverse?
                         (list ({'> '< '>= '<= '< '> '<= '>= '= '=} symbol)
                               cutoff
                               '?value)
                         (list symbol '?value cutoff))
            q          {:find '[?id]
                        :in '[$p]
                        :timeout 30000
                        :where [['$p '?e :row/id '?id]
                                ['$p '?e attribute '?value] [predicate]]}
            ;; A find without the entity would run as one DISTINCT
            ;; statement; fact access is the path under test.
            explained  (d/explain {:run? true} q
                                  (pg/source accepted
                                             (-> *profile*
                                                 (dissoc :fetch-size)
                                                 (assoc :relational? false))))
            case-label (pr-str [attribute predicate])]
        (is (= (set (d/q q facts)) (set (d/q q provider))) case-label)
        (is (= n (:result-rows explained)) case-label)
        (is (= n (read-rows explained)) case-label)
        (is (some #(contains? (:prefilters %) 2)
                  (mapcat :steps (:regions explained)))
            case-label)))
    (let [q {:find '[?id]
             :in '[$p ?cutoff]
             :timeout 30000
             :where '[[$p ?e :row/id ?id] [$p ?e :row/amount ?amount]
                      [(> ?amount ?cutoff)]]}]
      (is (= (set (d/q q facts 99M)) (set (d/q q provider 99M)))))
    ;; The decimal/double range includes 99.0000 in SQL. The core residual
    ;; removes that row. Mixed equality has no conservative SQL prefilter.
    (doseq [[predicate reads prefilter?] [['(> ?amount 99.0) 11 true]
                                          ['(= ?amount 99.0) 1000 false]]]
      (let [q         {:find '[?id]
                       :in '[$p]
                       :timeout 30000
                       :where (conj '[[$p ?e :row/id ?id]
                                      [$p ?e :row/amount ?amount]]
                                    [predicate])}
            explained (d/explain {:run? true} q provider)
            expected  (set (d/q q facts))]
        (is (= expected (set (d/q q provider))) (pr-str predicate))
        (is (= (count expected) (:result-rows explained)) (pr-str predicate))
        (is (= reads (read-rows explained)) (pr-str predicate))
        (is (= prefilter?
               (boolean (some #(contains? (:prefilters %) 2)
                              (mapcat :steps (:regions explained)))))
            (pr-str predicate))))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest delegated-aggregates-preserve-find-with-and-empty-input-semantics
  (let [queries
        ['[:find (count ?status) :in $p :where [$p ?e :order/status ?status]]
         '[:find (count ?status) :with ?e :in $p :where
           [$p ?e :order/status ?status]]
         '[:find (count-distinct ?status) :with ?e :in $p :where
           [$p ?e :order/status ?status]]
         '[:find ?status (count ?e) :in $p :where [$p ?e :order/status ?status]]
         '[:find (sum ?amount) :in $p :where [$p ?e :order/amount ?amount]]
         '[:find (sum ?amount) :with ?e :in $p :where
           [$p ?e :order/amount ?amount]]
         '[:find (min ?amount) (max ?amount) :in $p :where
           [$p ?e :order/amount ?amount]]
         '[:find (sum ?id) :in $p :where [$p ?e :order/id ?id] [(>= ?id 0)]]
         '[:find (count ?e) :in $p :where [$p ?e :order/id ?id] [(> ?id 99)]]
         '[:find (count ?e) . :in $p :where [$p ?e :order/id ?id]]
         '[:find [(count ?status) ...] :in $p :where
           [$p ?e :order/status ?status]]
         '[:find [(count ?e) (sum ?amount)] :in $p :where
           [$p ?e :order/amount ?amount]]
         {:find '[?status (count ?e)]
          :in '[$p]
          :order-by '[1 :desc ?status :asc]
          :limit 1
          :where '[[$p ?e :order/status ?status]]}
         {:find '[?status (count ?e)]
          :keys '[status total]
          :in '[$p]
          :where '[[$p ?e :order/status ?status]]}]]
    (doseq [q queries]
      (let [provider  (source)
            explained (d/explain {:run? true} q provider)
            actual    (d/q q provider)
            expected  (d/q q (eager))]
        (is (if (or (set? expected) (seq? expected))
              (and (= (count expected) (count actual))
                   (every? (fn [row] (some #(QueryKey/equals row %) actual))
                           expected))
              (QueryKey/equals expected actual))
            (pr-str [q expected actual]))
        (is (relational-plan? explained) (pr-str q))
        (is (<= (read-rows explained) 2))
        (is (zero? (:live-sessions (pg/statistics provider))))))))

(deftest relational-distinctness-preserves-decimal-scale-and-repeated-variables
  (sql! (str "CREATE TABLE "
             (table "decimal_keys")
             " (id bigint PRIMARY KEY, a numeric, b numeric)"))
  (sql! (str "INSERT INTO "
             (table "decimal_keys")
             " VALUES (1,1.0,1.00),(2,1.00,1.0),(3,2.0,2.0)"))
  (let [accepted (pg/accept-mapping (pg/discover *profile*
                                                 [*schema* "decimal_keys"])
                                    {:source-instance-id unit/source-id
                                     :relation-id :test/decimal-keys
                                     :identity-attribute :row/id
                                     :attributes {:row/a "a" :row/b "b"}})
        compiled (mapping/compile-logical-mapping accepted)
        facts    (vec (mapcat (fn [[id a b]]
                                (mapping/project-facts compiled
                                                       [id]
                                                       {:row/a a :row/b b}))
                        [[1 1.0M 1.00M] [2 1.00M 1.0M] [3 2.0M 2.0M]]))
        queries  ['[:find ?a (count ?e) :in $p :where [$p ?e :row/a ?a]]
                  '[:find (count ?a) (count-distinct ?a) (sum ?a) :in $p :where
                    [$p ?e :row/a ?a]]
                  '[:find ?a ?x ?y :in $p :where [$p ?x :row/a ?a]
                    [$p ?y :row/b ?a]]
                  '[:find ?a ?b :in $p :where [$p ?x :row/a ?a]
                    [$p ?y :row/b ?b] [(= ?a ?b)]]]]
    (doseq [q queries]
      (let [provider (pg/source accepted *profile*)
            expected (d/q q facts)
            actual   (d/q q provider)]
        (is (= (count expected) (count actual)))
        (is (every? (fn [row] (some #(QueryKey/equals row %) actual)) expected))
        (is (relational-plan? (d/explain {:run? false} q provider)))))
    (let [q '[:find (min ?a) :in $p :where [$p ?e :row/a ?a]]]
      (is (not
            (relational-plan?
              (d/explain {:run? false} q (pg/source accepted *profile*))))))))

(deftest unused-native-inputs-keep-relational-delegation
  (let [q        '{:find  [?id]
                   :in    [$ $p]
                   :where [[$p ?e :order/id ?id]
                           (not [$p ?e :order/amount _])]}
        native   (d/empty-db)
        provider (source)
        ;; A native database the query reads keeps it from delegating
        ;; whole: its part outside the negation joins the native read.
        reads    (update q :where conj '[?e :order/id ?id])
        policies #(set (map :policy
                            (:regions (d/explain {:run? false} % native
                                                 provider))))]
    (is (= #{[2]} (set (d/q q native provider)) (set (d/q q native (eager)))))
    (is (= #{:relational-v1} (policies q)))
    (is (contains? (policies reads) :relational-fragment-v1))
    (is (= (set (d/q reads native (eager)))
           (set (d/q reads native provider))))))

(deftest delegated-aggregates-enforce-output-row-and-input-conversion-limits
  (sql!
    (str "UPDATE " (table "orders") " SET title=repeat('x',100000) WHERE id=1"))
  (let [provider (source {:max-row-bytes 128})
        q        '[:find (count ?title) :in $p :where
                   [$p ?e :order/title ?title]]]
    (is (= #{[3]} (set (d/q q provider))))
    (is (zero? (:live-sessions (pg/statistics provider)))))
  (sql!
    (str "UPDATE " (table "orders") " SET amount='NaN'::numeric WHERE id=1"))
  (let [provider (source)
        q        '[:find (sum ?amount) :in $p :where
                   [$p ?e :order/amount ?amount]]]
    (is (= :query-source/invalid (category #(d/q q provider))))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest cross-table-joins-and-aggregates-share-the-acquired-snapshot
  (sql! (str "CREATE TABLE "
             (table "customers")
             " (id bigint PRIMARY KEY, name text)"))
  (sql! (str "INSERT INTO " (table "customers") " VALUES (7,'Ada'),(8,'Bo')"))
  (let [customers      (pg/accept-mapping (pg/discover *profile*
                                                       [*schema* "customers"])
                                          {:source-instance-id unit/source-id
                                           :relation-id :sales/customers
                                           :identity-attribute :customer/id
                                           :attributes {:customer/name "name"}})
        type           (get-in customers [:identity :type])
        orders         (pg/accept-mapping
                         (pg/discover *profile* [*schema* "orders"])
                         {:source-instance-id unit/source-id
                          :relation-id :sales/linked
                          :identity-attribute :order/id
                          :attributes {:order/customer
                                       {:column "owner"
                                        :reference
                                        {:type type
                                         :domain (get-in
                                                   type
                                                   [:parameters
                                                    :identity-domain-id])}}}})
        order-facts    (vec (mapcat #(mapping/project-facts
                                       (mapping/compile-logical-mapping orders)
                                       [(:order/id %)]
                                       {:order/customer
                                        (when (:order/owner %)
                                          (ref/entity-ref type
                                                          [(:order/owner %)]))})
                              records))
        customer-facts (vec (mapcat (fn [[id name]]
                                      (mapping/project-facts
                                        (mapping/compile-logical-mapping
                                          customers)
                                        [id]
                                        {:customer/name name}))
                              [[7 "Ada"] [8 "Bo"]]))
        where          '[[$o ?order :order/id ?id]
                         [$o ?order :order/customer ?customer]
                         [$c ?customer :customer/name ?name]]]
    (doseq [find ['[?id ?customer ?name] '[?name (count ?order)]]]
      (let [q         {:find find :in '[$o $c] :where where}
            orders    (pg/source orders *profile*)
            customers (pg/source customers *profile*)
            explained (d/explain {:run? true} q orders customers)]
        (is (= (set (d/q q order-facts customer-facts))
               (set (d/q q orders customers))))
        (is (relational-plan? explained))
        (is (= 1 (count (set (map :session-id (:sources explained))))))
        (is (= 1 (count (:cursors explained))))
        (is (<= (read-rows explained) 3))
        (is (zero? (:live-sessions (pg/statistics orders))))))))

(deftest fused-separate-and-eager-queries-have-the-same-complete-results
  (let [queries
        [(query '[?id ?title ?amount]
                '[[$p ?e :order/id ?id] [$p ?e :order/title ?title]
                  [$p ?e :order/amount ?amount]])
         (query '[?id]
                '[[$p ?e :order/id ?id] [$p ?e :order/title _]
                  [$p ?e :order/note _]])
         (query '[?title]
                '[[$p ?e :order/status "paid"] [$p ?e :order/title ?title]])
         (query '[?amount]
                '[[$p ?e :order/title "Alpha"] [$p ?e :order/amount ?amount]])
         (query '[?id ?stamp]
                '[[$p ?e :order/id ?id] [$p ?e :order/stamp ?stamp]])
         (query '[?a ?b]
                '[[$p ?x :order/owner ?owner] [$p ?y :order/owner ?owner]
                  [$p ?x :order/id ?a] [$p ?y :order/id ?b]])
         (query '[?id ?v]
                '[[$p ?e :order/id ?id] [$p ?e :order/title ?v]
                  [$p ?e :order/status ?v]])
         (query '[?id] '[[$p ?e :order/id ?id] [$p ?e :order/amount 10.25M]])
         (query '[?title] '[[$p ?e :order/id 1N] [$p ?e :order/title ?title]])
         (query '[?title] '[[$p ?e :order/id 1.5] [$p ?e :order/title ?title]])
         (query '[?id]
                '[[$p ?e :order/id ?id] [(> ?id 2)]
                  [$p ?e :order/status "paid"]])
         (assoc (query '[(count ?status)]
                       '[[$p ?e :order/status ?status] [$p ?e :order/amount _]])
                :with
                '[?e])]]
    (doseq [q          queries
            fusion?    [false true]
            fetch-size [1 3]]
      (let [provider (source {:fusion? fusion? :fetch-size fetch-size})]
        (is (= (set (d/q (dissoc q :query-source) (eager)))
               (set (d/q q provider)))
            (pr-str [fusion? q]))
        (is (zero? (:live-sessions (pg/statistics provider))))))))

(deftest explain-shows-fusion-and-fewer-round-trips
  (let [q        (query '[?id ?title ?amount]
                        '[[$p ?e :order/id ?id] [$p ?e :order/title ?title]
                          [$p ?e :order/amount ?amount]])
        ;; Fact access is the path under test, not one DISTINCT statement.
        fused    (d/explain {:run? true} q (source {:relational? false}))
        separate (d/explain {:run? true} q (source {:fusion? false
                                                    :relational? false}))
        steps    (mapcat :steps (:regions fused))
        calls    #(reduce +
                          (map (comp :external-requests :metrics)
                               (:cursors %)))]
    (is (some #(= 3 (count (:covers %))) steps))
    (is (< (calls fused) (calls separate)))
    (is (= (:result-rows fused) (:result-rows separate) 2))
    (is (every? #(= :snapshot (:consistency %)) (:sources fused)))
    (is (not (.contains (pr-str fused) "DROP TABLE")))
    (is (not (.contains (pr-str fused) "jdbc:postgresql")))))

(deftest wide-two-entity-queries-keep-complete-plans-under-the-candidate-cap
  (let [attributes (into {}
                         (map #(vector (keyword "row" (str "value" %)) "title"))
                         (range 11))
        accepted   (pg/accept-mapping (pg/discover *profile*
                                                   [*schema* "orders"])
                                      {:source-instance-id unit/source-id
                                       :relation-id :test/wide
                                       :identity-attribute :row/id
                                       :attributes attributes})
        compiled   (mapping/compile-logical-mapping accepted)
        facts      (vec (mapcat #(mapping/project-facts
                                   compiled
                                   [(:order/id %)]
                                   (zipmap (keys attributes)
                                           (repeat (:order/title %))))
                          records))
        entities   (mapv #(ref/entity-ref (get-in accepted [:identity :type])
                                          [%])
                         [1 2 4 99])
        where      (conj (mapv (fn [i] ['$p '?e (keyword "row" (str "value" i))
                                        (symbol (str "?v" i))])
                               (range 11))
                         '[$p ?other :row/id ?other-id])
        q          (assoc (query '[?v0 ?other-id] where) :in '[$p [?e ...]])
        expected   (set (d/q (dissoc q :query-source) facts entities))]
    (is (= 8 (count expected)))
    (doseq [fusion? [false true]
            cap     [nil (if fusion? 2 12)]]
      (let [provider  (pg/source accepted (assoc *profile* :fusion? fusion?))
            q         (cond-> q
                        cap (assoc-in [:query-source :planning
                                       :max-alternatives]
                              cap))
            explained (d/explain {:run? true} q provider entities)]
        (is (= expected (set (d/q q provider entities))) (pr-str [fusion? cap]))
        (is (= (count expected) (:result-rows explained)))
        (is (= 12
               (count (set (mapcat :covers
                             (mapcat :steps (:regions explained)))))))
        (is (zero? (:live-sessions (pg/statistics provider))))))
    (let [provider (pg/source accepted *profile*)]
      (is (= :query-source/limit
             (category
               #(d/q (assoc-in q [:query-source :planning :max-alternatives] 1)
                     provider
                     entities))))
      (is (zero? (:live-sessions (pg/statistics provider)))))))

(deftest dependent-inputs-entities-native-joins-and-rules
  (let [q      (assoc (query '[?id ?title ?witness]
                             '[[$p ?e :order/id ?id]
                               [$p ?e :order/title ?title]])
                      :in
                      '[$p [[?id ?witness]]])
        inputs [[1 :a] [1 :b] [2 :c] [99 :d]]]
    (doseq [fusion? [false true]]
      (is (= (set (d/q (dissoc q :query-source) (eager) inputs))
             (set (d/q q (source {:fusion? fusion?}) inputs)))))
    (let [type         (get-in *accepted* [:identity :type])
          entity-query '[:find ?title :in $p ?e :where
                         [$p ?e :order/title ?title]]]
      (is (= #{["Alpha"]}
             (set (d/q entity-query (source) (ref/entity-ref type [1]))))))
    (let [conn (d/create-conn nil
                              {:triage/id {:db/valueType :db.type/long}
                               :triage/priority {:db/valueType :db.type/long}}
                              {:kv-opts {:inmemory? true}
                               :background-sampling? false})]
      (try (d/transact! conn
                        [{:triage/id 1 :triage/priority 10}
                         {:triage/id 2 :triage/priority 1}])
           (is (= #{["Alpha"]}
                  (set (d/q '[:find ?title :in $ $p :where
                              [?t :triage/id ?id]
                              [?t :triage/priority ?priority] [(> ?priority 9)]
                              [$p ?e :order/id ?id] [$p ?e :order/title ?title]]
                            @conn
                            (source)))))
           (finally (d/close conn))))
    (let [rules '[[(paid ?e ?title) [$p ?e :order/status "paid"]
                   [$p ?e :order/title ?title]]]
          q     '[:find ?title :in $p % :where (paid ?e ?title)]]
      (is (= (set (d/q q (eager) rules)) (set (d/q q (source) rules)))))))

(defn request
  [provider ctl]
  {:control ctl
   :query-id (random-uuid)
   :spi-version 2
   :features #{}
   :consistency :snapshot
   :limits (control/limits ctl)
   :authorization nil
   :source-descriptors [(spi/-source-info provider)]})
(defn planning-request
  [provider request clauses available]
  (merge request
         {:source-symbol '$p
          :region-id 0
          :scope-id (get-in (spi/-source-info provider) [:scope :id])
          :source-descriptor (spi/-source-info provider)
          :bindings {}
          :available-inputs available
          :max-alternatives 32
          :clauses clauses}))
(defn alternatives
  [provider session request clauses available]
  (:alternatives (spi/-plan-source
                   provider
                   session
                   (planning-request provider request clauses available))))
(defn open
  [provider session request alternative bindings]
  (spi/-open-cursor
    session
    (cond-> (merge (select-keys request
                                [:control :query-id :spi-version :features
                                 :authorization :consistency :limits])
                   {:source-symbol '$p
                    :region-id 0
                    :scope-id (get-in (spi/-source-info provider) [:scope :id])
                    :definition-fingerprint (:definition-fingerprint
                                              (spi/-source-info provider))
                    :alternative-id (:id alternative)
                    :plan (:plan alternative)})
      bindings (assoc :bindings bindings))))
(defn consume
  [cursor ctl alternative dependent?]
  (loop [all []
         ids []]
    (let [fetch    {:control ctl :max-rows 1 :max-bytes 1048576}
          raw      (spi/-next-batch! cursor fetch)
          accepted (batch/accept! {:control ctl}
                                  (:columns alternative)
                                  dependent?
                                  fetch
                                  raw
                                  identity)]
      (spi/release! (:reservation accepted))
      (if (:exhausted? accepted)
        {:rows (into all (:rows accepted))
         :ids (into ids (:binding-ids accepted))}
        (recur (into all (:rows accepted))
               (into ids (:binding-ids accepted)))))))
(defn released?
  [ctl]
  (every? zero? (vals (dissoc (control/usage ctl) :external-requests))))

(deftest snapshot-replay-planning-and-binding-ids
  (let [provider  (source)
        ctl       (control/create)
        request   (request provider ctl)
        session   (spi/-open-session provider request)
        type      (get-in *accepted* [:identity :type])
        clauses   [{:id 0
                    :kind :pattern
                    :terms '[[:var ?e] [:const :order/title] [:var ?title]]}]
        available [{:variable '?e :type type :nullable? false}]
        inputs    [{:binding-id 91 :values [(ref/entity-ref type [1])]}
                   {:binding-id 92 :values [(ref/entity-ref type [2])]}
                   {:binding-id 93 :values [(ref/entity-ref type [99])]}]]
    (try
      (let [before (:external-requests (control/usage ctl))
            alternative
            (first (alternatives provider session request clauses available))]
        (is (= before (:external-requests (control/usage ctl))))
        (sql!
          (str "UPDATE " (table "orders") " SET title='changed' WHERE id=1"))
        (dotimes [_ 2]
          (let [cursor (open provider session request alternative inputs)]
            (try (let [{:keys [rows ids]} (consume cursor ctl alternative true)]
                   (is (= [91 92] ids))
                   (is (= ["Alpha" "βeta"] (mapv second rows))))
                 (finally (spi/-close-cursor! cursor)
                          (spi/-close-cursor! cursor)))))
        (is (= :query-source/stale-definition
               (category #(spi/-open-cursor session
                                            {:definition-fingerprint
                                             "stale"})))))
      (finally (spi/-close-session! session) (spi/-close-session! session)))
    (is (released? ctl))
    (is (zero? (:live-sessions (pg/statistics provider))))
    (control/close! ctl)))

(deftest batched-lookups-preserve-binding-ids-and-equality
  (let [entity-type (get-in *accepted* [:identity :type])
        entity      #(ref/entity-ref entity-type [%])
        stamp       (:order/stamp (first records))]
    (doseq [[attribute variable type values]
            [[:order/title '?value :string ["βeta" "Alpha" "missing"]]
             [:order/status '?value :string ["paid" "held" "missing"]]
             [:order/amount '?value :bigdec [10.2500M 10.25M 99M 30.0000M]]
             [:order/stamp '?value :data
              [stamp (.plusNanos ^Instant stamp 1000)]]
             [:order/title '?e entity-type
              [(entity 2) (entity 1) (entity 99)]]]]
      (let [provider (source {:fetch-size 2})
            ctl (control/create)
            request (request provider ctl)
            session (spi/-open-session provider request)
            clauses [{:id 0
                      :kind :pattern
                      :terms [[:var '?e] [:const attribute] [:var '?value]]}
                     {:id 1
                      :kind :pattern
                      :terms '[[:var ?e] [:const :order/id] [:var ?id]]}]
            available [{:variable variable :type type :nullable? false}]
            alternative
            (first (alternatives provider session request clauses available))

            inputs
            (mapv (fn [i x] {:binding-id (+ 90 i) :values [x]}) (range) values)

            q {:find '[?witness ?id]
               :in ['$p [[variable '?witness]]]
               :where [['$p '?e attribute '?value] '[$p ?e :order/id ?id]]}
            expected (set (d/q q
                               (eager)
                               (mapv #(vector (first (:values %))
                                              (:binding-id %))
                                     inputs)))]
        (try (let [cursor (open provider session request alternative inputs)]
               (try
                 (let [{:keys [rows ids]} (consume cursor ctl alternative true)
                       columns (map :variable (:columns alternative))
                       actual  (set (map (fn [id row] [id
                                                       (get (zipmap columns row)
                                                            '?id)])
                                         ids
                                         rows))]
                   (is (= expected actual) (pr-str attribute))
                   (is (<= (:external-requests (spi/-cursor-metrics cursor))
                           10)))
                 (finally (spi/-close-cursor! cursor))))
             (finally (spi/-close-session! session)))
        (is (released? ctl))
        (is (zero? (:live-sessions (pg/statistics provider))))
        (control/close! ctl)))))

(deftest thousands-of-dependent-keys-fit-the-default-request-budget
  (sql! (str "CREATE TABLE "
             (table "bulk")
             " (id bigint PRIMARY KEY, value bigint)"))
  (sql! (str "INSERT INTO "
             (table "bulk")
             " SELECT i, i*10 FROM generate_series(1,1200) i"))
  (let [accepted (pg/accept-mapping (pg/discover *profile* [*schema* "bulk"])
                                    {:source-instance-id unit/source-id
                                     :relation-id :test/bulk
                                     :identity-attribute :row/id
                                     :attributes {:row/value "value"}})
        entity   #(ref/entity-ref (get-in accepted [:identity :type]) [%])
        inputs   (conj (mapv #(vector (entity %) :original) (range 1 1201))
                       [(entity 1) :duplicate]
                       [(entity 99999) :missing])
        q        {:find '[?id ?value ?witness]
                  :in '[$p [[?e ?witness]]]
                  :where '[[$p ?e :row/id ?id] [$p ?e :row/value ?value]]
                  :timeout 30000
                  :query-source {:limits {:batch-rows 7}}}
        expected (conj (set (map #(vector % (* 10 %) :original) (range 1 1201)))
                       [1 10 :duplicate])]
    (doseq [fusion?  [false true]
            variable '[?e ?id]]
      (let [inputs    (if (= variable '?e)
                        inputs
                        (mapv (fn [[entity witness]] [(first (ref/key-tuple
                                                               entity))
                                                      witness])
                              inputs))
            q         (assoc q :in ['$p [[variable '?witness]]])
            provider  (pg/source
                        accepted
                        (assoc (dissoc *profile* :fetch-size) :fusion? fusion?))
            explained (d/explain {:run? true} q provider inputs)
            requests  (reduce +
                              (map #(get-in % [:metrics :external-requests])
                                   (:cursors explained)))]
        (is (= expected (set (d/q q provider inputs))))
        (is (= (count expected) (:result-rows explained)))
        ;; Entity references reach the binding-byte cap before the row cap;
        ;; separate accesses also collect entity keys for their second
        ;; step.
        (is (< requests
               (if (and fusion?
                        (= variable '?id))
                 32
                 128))
            (pr-str {:lookup variable :fusion? fusion? :requests requests}))
        (is (zero? (:live-sessions (pg/statistics provider))))))))

(deftest larger-default-fetches-stream-a-hundred-thousand-rows-within-budget
  (sql! (str "CREATE TABLE " (table "scan") " (id bigint PRIMARY KEY)"))
  (sql! (str "INSERT INTO "
             (table "scan")
             " SELECT i FROM generate_series(1,100000) i"))
  (let [accepted (pg/accept-mapping (pg/discover *profile* [*schema* "scan"])
                                    {:source-instance-id unit/source-id
                                     :relation-id :test/scan
                                     :identity-attribute :row/id
                                     :attributes {}})
        provider (pg/source accepted (dissoc *profile* :fetch-size))
        ctl      (control/create)
        request  (request provider ctl)
        session  (spi/-open-session provider request)]
    (try
      (let [clauses     [{:id 0
                          :kind :pattern
                          :terms '[[:ignore] [:const :row/id] [:var ?id]]}]
            alternative (first
                          (alternatives provider session request clauses []))
            cursor      (open provider session request alternative nil)]
        (try
          ;; Stream and release pages; core result materialization has
          ;; separate memory charges and is not part of this adapter
          ;; request-budget check.
          (let [[rows total]
                (loop [rows  0
                       total 0]
                  (let [fetch {:control ctl :max-rows 4096 :max-bytes 1048576}
                        batch (batch/accept! {:control ctl}
                                             (:columns alternative)
                                             false
                                             fetch
                                             (spi/-next-batch! cursor fetch)
                                             identity)
                        rows  (+ rows (:row-count batch))
                        total (+ total (reduce + (map first (:rows batch))))]
                    (spi/release! (:reservation batch))
                    (if (:exhausted? batch) [rows total] (recur rows total))))]
            (is (= [100000 5000050000] [rows total]))
            (is (< (:external-requests (control/usage ctl)) 800)))
          (finally (spi/-close-cursor! cursor))))
      (finally (spi/-close-session! session)))
    (is (released? ctl))
    (is (zero? (:live-sessions (pg/statistics provider))))
    (let [q         '[:find (count ?id) . :in $p :where [$p _ :row/id ?id]]
          explained (d/explain {:run? true} q provider)]
      (is (= 100000 (d/q q provider)))
      (is (relational-plan? explained))
      (is (= 1 (read-rows explained))))
    (control/close! ctl)))

(deftest output-batches-use-the-requested-byte-window-and-shrink-under-pressure
  (sql! (str "CREATE TABLE "
             (table "output_batches")
             " (id bigint PRIMARY KEY, payload text)"))
  (sql! (str "INSERT INTO "
             (table "output_batches")
             " SELECT i,repeat('x',2000) FROM generate_series(1,100) i"))
  (let [accepted (pg/accept-mapping (pg/discover *profile*
                                                 [*schema* "output_batches"])
                                    {:source-instance-id unit/source-id
                                     :relation-id :test/output-batches
                                     :identity-attribute :output/id
                                     :attributes {:output/payload "payload"}})
        provider (pg/source
                   accepted
                   (assoc *profile* :fetch-size 128 :relational? false))]
    (doseq [pressure? [false true]]
      (let [ctl     (control/create)
            request (request provider ctl)
            session (spi/-open-session provider request)]
        (try
          (let [clauses [{:id 0
                          :kind :pattern
                          :terms '[[:ignore] [:const :output/payload]
                                   [:var ?payload]]}]
                alternative
                (first (alternatives provider session request clauses []))

                cursor (open provider session request alternative nil)
                held (when pressure?
                       (spi/reserve! ctl
                                     {:retained-bytes
                                      (- (:retained-bytes (control/limits ctl))
                                         (:retained-bytes (control/usage ctl))
                                         98304)}))]
            (try (let [fetch  {:control ctl :max-rows 100 :max-bytes 1048576}
                       result (batch/accept! {:control ctl}
                                             (:columns alternative)
                                             false
                                             fetch
                                             (spi/-next-batch! cursor fetch)
                                             identity)]
                   (try (is (= (repeat (:row-count result)
                                       [(apply str (repeat 2000 "x"))])
                               (:rows result)))
                        (if pressure?
                          (is (< 0 (:row-count result) 100))
                          (do (is (= 100 (:row-count result)))
                              (is (> (:byte-count result) 65536))))
                        (is (<= (:byte-count result) (:max-bytes fetch)))
                        (finally (spi/release! (:reservation result)))))
                 (finally (when held (spi/release! held))
                          (spi/-close-cursor! cursor))))
          (finally (spi/-close-session! session)))
        (is (released? ctl))
        (control/close! ctl)))))

(deftest fetch-pages-shrink-to-fit-the-shared-memory-budget
  (doseq [max-row-bytes [16384 1048576]]
    (let [provider (pg/source *accepted*
                              (assoc (dissoc *profile* :fetch-size)
                                     :max-row-bytes
                                     max-row-bytes))
          ctl      (control/create {:limits {:retained-bytes (* 16 1024 1024)}})
          request  (request provider ctl)
          session  (spi/-open-session provider request)]
      (try (let [clauses [{:id 0
                           :kind :pattern
                           :terms '[[:var ?e] [:const :order/title]
                                    [:var ?title]]}]
                 alternative
                 (first (alternatives provider session request clauses []))]
             (if (= max-row-bytes 16384)
               (let [cursor (open provider session request alternative nil)]
                 (try (is (= #{"Alpha" "βeta" "x'; DROP TABLE orders; --"}
                             (set (map second
                                       (:rows (consume cursor
                                                       ctl
                                                       alternative
                                                       false))))))
                      (finally (spi/-close-cursor! cursor))))
               (is (= :query-source/limit
                      (category
                        #(open provider session request alternative nil))))))
           (finally (spi/-close-session! session)))
      (is (released? ctl))
      (is (zero? (:live-sessions (pg/statistics provider))))
      (control/close! ctl))))

(deftest used-schema-drift-fails-unrelated-additions-do-not
  (let [provider (source)
        q        '[:find ?title :in $p :where [$p ?e :order/title ?title]]]
    (sql! (str "ALTER TABLE " (table "orders") " ADD COLUMN unused integer"))
    (is (= 3 (count (d/q q provider))))
    (sql! (str "ALTER TABLE "
               (table "orders")
               " ALTER COLUMN title TYPE varchar(100)"))
    (is (= :query-source/stale-definition (category #(d/q q provider))))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest composite-keys-quoted-identifiers-and-typed-references
  (sql!
    (str
      "CREATE TABLE "
      (table "odd\"table")
      (str " (tenant text, id bigint, parent bigint, \"odd\"\"name\" text, "
           "PRIMARY KEY (tenant,id))")))
  (sql! (str "INSERT INTO "
             (table "odd\"table")
             " VALUES ('a',1,7,'left'),('b',1,8,'right')"))
  (let [catalog  (pg/discover *profile* [*schema* "odd\"table"])
        domain   [unit/source-id :people 0]
        type     (mapping/entity-type ref/type-contract domain [:long])
        accepted (pg/accept-mapping catalog
                                    {:source-instance-id unit/source-id
                                     :relation-id :test/quoted
                                     :identity-attribute :row/key
                                     :attributes {:row/title "odd\"name"
                                                  :row/parent {:column "parent"
                                                               :reference
                                                               {:domain domain
                                                                :type type}}}})
        provider (pg/source accepted *profile*)]
    (is (= #{[["a" 1] "left" (ref/entity-ref type [7])]
             [["b" 1] "right" (ref/entity-ref type [8])]}
           (set (d/q '[:find ?key ?title ?parent :in $p :where
                       [$p ?e :row/key ?key] [$p ?e :row/title ?title]
                       [$p ?e :row/parent ?parent]]
                     provider))))
    (is (= #{["right"]}
           (set (d/q '[:find ?title :in $p ?key :where [$p ?e :row/key ?key]
                       [$p ?e :row/title ?title]]
                     provider
                     ["b" 1]))))
    (is (= #{["left" :a] ["right" :b] ["left" :duplicate]}
           (set (d/q '[:find ?title ?witness :in $p [[?key ?witness]] :where
                       [$p ?e :row/key ?key] [$p ?e :row/title ?title]]
                     provider
                     [[["a" 1] :a] [["b" 1] :b] [["a" 1] :duplicate]
                      [["missing" 1] :missing]]))))
    (is (= #{["left"] ["right"]}
           (set (d/q '[:find ?title :in $p [?parent ...] :where
                       [$p ?e :row/parent ?parent] [$p ?e :row/title ?title]]
                     provider
                     (mapv #(ref/entity-ref type [%]) [8 7 99])))))))

(deftest aliases-and-relations-share-one-session
  (let [provider (source)
        other    (pg/source (pg/accept-mapping
                              (pg/discover *profile* [*schema* "orders"])
                              {:source-instance-id unit/source-id
                               :relation-id :sales/owners
                               :identity-attribute :other/id
                               :attributes {:other/owner "owner"}})
                            *profile*)
        q        '[:find ?id ?title ?owner :in $a $b :where
                   [$a ?e :order/id ?id] [$a ?e :order/title ?title]
                   [$b ?e :other/owner ?owner]]
        result   (d/explain {:run? true} q provider other)]
    (is (= 2 (:result-rows result)))
    (is (= 1 (count (set (map :session-id (:sources result))))))
    (is (zero? (:live-sessions (pg/statistics provider))))
    (is (zero? (:live-sessions (pg/statistics other))))))

(deftest persisted-mappings-reopen-with-runtime-profile
  (let [path (u/tmp-dir (str "federation-postgres-reopen-" (random-uuid)))
        conn (d/get-conn path {} {:background-sampling? false})]
    (try (install/install!
           conn
           {:postgres {:datalevin/definition-kind :source
                       :datalevin.federation/definition
                       {:format-version 1
                        :source-instance-id unit/source-id
                        :provider :postgres
                        :profile :tests/postgres}}
            :sales/orders
            {:datalevin/definition-kind :relation
             :datalevin.federation/definition
             {:format-version 1 :source :postgres :accepted *accepted*}}}
           {:expected-versions {:postgres nil :sales/orders nil}})
         (d/close conn)
         (let [reopened (d/get-conn path)]
           (try (let [loaded   (install/load-definitions reopened)
                      accepted (get-in loaded
                                       [:compiled :sales/orders :accepted])]
                  (is (= 4
                         (count (d/q '[:find ?id :in $p :where
                                       [$p ?e :order/id ?id]]
                                     (pg/source accepted *profile*))))))
                (finally (d/close reopened))))
         (finally (d/close conn) (u/delete-files path)))))

(deftest budgets-and-large-rows-fail-without-partial-success
  (let [q (query '[?title] '[[$p ?e :order/title ?title]])]
    (doseq [limits [{:external-requests 1} {:retained-bytes 1024}
                    {:batch-bytes 1}]]
      (let [provider (source)]
        (is (= :query-source/limit
               (category #(d/q (assoc-in q [:query-source :limits] limits)
                               provider))))
        (is (zero? (:live-sessions (pg/statistics provider))))))
    (sql! (str "UPDATE "
               (table "orders")
               " SET title=repeat('x',100000) WHERE id=1"))
    (is (= :query-source/limit
           (category #(d/q q (source {:max-row-bytes 128})))))))

(deftest blocked-acquisition-observes-deadline-and-releases-everything
  (let [provider (source)
        ctl      (control/create {:timeout-ms 150})
        request  (request provider ctl)]
    (.setAutoCommit ^Connection *db* false)
    (try (sql! (str "LOCK TABLE " (table "orders") " IN ACCESS EXCLUSIVE MODE"))
         (let [start (System/nanoTime)]
           (is (= :query/timeout
                  (category #(spi/-open-session provider request))))
           (is (< (/ (- (System/nanoTime) start) 1e6) 3000)))
         (finally (.rollback ^Connection *db*)
                  (.setAutoCommit ^Connection *db* true)))
    (is (released? ctl))
    (is (zero? (:live-sessions (pg/statistics provider))))
    (control/close! ctl)))

(deftest statement-timeout-follows-the-invocation-and-honors-explicit-caps
  (doseq [[timeout-ms profile-options expected?]
          [[nil {} #(= 10000 %)] [60000 {} #(< 10000 % 60001)]
           [60000 {:statement-timeout-ms 1200000} #(< 10000 % 60001)]
           [60000 {:statement-timeout-ms 250} #(= 250 %)]]]
    (let [ctl (control/create {:timeout-ms timeout-ms})]
      (try
        (with-open [conn (DriverManager/getConnection (:jdbc-url *profile*))]
          (let [context {:connection conn
                         :profile (jdbc/profile! (merge *profile*
                                                        profile-options))
                         :control ctl
                         :cancelled (atom false)}]
            (jdbc/begin! context)
            (is
              (expected?
                (first
                  (jdbc/query!
                    context
                    :acquisition
                    (str "SELECT setting::bigint FROM pg_settings WHERE "
                         "name='statement_timeout'")
                    []
                    #(.getLong ^java.sql.ResultSet % 1)))))))
        (finally (control/close! ctl)))))
  (let [provider (source {:statement-timeout-ms 500})
        q        '{:find [(count ?e)]
                   :in [$p]
                   :where [[$p ?e :order/title ?title]]
                   :timeout 5000}]
    (.setAutoCommit ^Connection *db* false)
    (try (sql! (str "LOCK TABLE " (table "orders") " IN ACCESS EXCLUSIVE MODE"))
         (is (= {:error :query/timeout
                 :phase :acquisition
                 :limit :statement-timeout}
                (select-keys (error #(d/q q provider)) [:error :phase :limit])))
         (is (= {:error :query/timeout}
                (select-keys (error #(d/q (assoc q :timeout 150) provider))
                             [:error :limit])))
         (finally (.rollback ^Connection *db*)
                  (.setAutoCommit ^Connection *db* true)))
    (is (= #{[3]} (set (d/q q provider))))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest shared-scan-and-lookup-conformance
  ;; Scalar attributes are the supported subset of the shared gate's :many
  ;; role.
  (doseq [fusion? [false true]]
    (let [provider (source {:fusion? fusion?})
          roles    {:identity :order/id
                    :value :order/title
                    :many :order/status}]
      (conformance/mapped-scan-semantics! provider (eager) roles)
      (conformance/mapped-lookup-semantics! provider (eager) roles))))

(deftest generated-scalar-relations-preserve-fusion-products-and-aggregates
  (sql! (str "CREATE TABLE "
             (table "generated")
             " (id bigint PRIMARY KEY, a bigint, b bigint, label text)"))
  (sql!
    (str
      "INSERT INTO " (table "generated")
      (str " SELECT i, CASE WHEN i%5<>0 THEN i%7 END, CASE WHEN i%3<>0 THEN "
           "i%7 END, ")
      (str "CASE WHEN i%4<>0 THEN 'label-' || (i%9)::text END FROM "
           "generate_series(1,64) i")))
  (let [accepted (pg/accept-mapping
                   (pg/discover *profile* [*schema* "generated"])
                   {:source-instance-id unit/source-id
                    :relation-id :test/generated
                    :identity-attribute :row/id
                    :attributes {:row/a "a" :row/b "b" :row/label "label"}})
        compiled (mapping/compile-logical-mapping accepted)
        eager    (vec (mapcat (fn [i]
                                (mapping/project-facts
                                  compiled
                                  [i]
                                  {:row/a (when-not (zero? (mod i 5)) (mod i 7))
                                   :row/b (when-not (zero? (mod i 3)) (mod i 7))
                                   :row/label (when-not (zero? (mod i 4))
                                                (str "label-" (mod i 9)))}))
                        (range 1 65)))
        queries  [(query '[?id ?a ?b]
                         '[[$p ?e :row/id ?id] [$p ?e :row/a ?a]
                           [$p ?e :row/b ?b]])
                  (query '[?id ?x]
                         '[[$p ?e :row/id ?id] [$p ?e :row/a ?x]
                           [$p ?e :row/b ?x]])
                  (query '[?label]
                         '[[$p ?e :row/a _] [$p ?e :row/b _]
                           [$p ?e :row/label ?label]])
                  (assoc (query '[(count ?label)]
                                '[[$p ?e :row/a _] [$p ?e :row/label ?label]])
                         :with
                         '[?e])
                  (query '[?id]
                         '[[$p ?e :row/id ?id] [(>= ?id 32)]
                           [$p ?e :row/a 3]])]]
    (doseq [fusion? [false true]
            q       queries]
      (is (= (set (d/q (dissoc q :query-source) eager))
             (set (d/q q
                       (pg/source accepted
                                  (assoc *profile*
                                         :fusion? fusion?
                                         :fetch-size 7)))))))))

(deftest exact-physical-types-and-unsupported-catalog-columns
  (sql!
    (str
      "CREATE TABLE " (table "types")
      (str " (id uuid PRIMARY KEY, small smallint, n integer, big bigint, f "
           "real, d double precision, ")
      "b boolean, bytes bytea, amount numeric, stamp timestamptz, nope jsonb)"))
  (sql!
    (str
      "INSERT INTO " (table "types")
      (str " VALUES "
           "('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa',-4,42,9007199254740993,1.25"
           ",2.5,false,")
      "decode('0001ff','hex'),1.2500,'2026-10-20 12:34:56.123456+00','{}')"))
  (let [catalog     (pg/discover *profile* [*schema* "types"])
        declaration {:source-instance-id unit/source-id
                     :relation-id :test/types
                     :identity-attribute :row/id
                     :attributes {:row/small "small"
                                  :row/n "n"
                                  :row/big "big"
                                  :row/f "f"
                                  :row/d "d"
                                  :row/b "b"
                                  :row/bytes "bytes"
                                  :row/amount "amount"
                                  :row/stamp "stamp"}}
        accepted    (pg/accept-mapping catalog declaration)
        provider    (pg/source accepted *profile*)
        q           '[:find ?id ?small ?n ?big ?f ?d ?b ?bytes ?amount ?stamp
                      :in $p :where
                      [$p ?e :row/id ?id] [$p ?e :row/small ?small]
                      [$p ?e :row/n ?n] [$p ?e :row/big ?big]
                      [$p ?e :row/f ?f] [$p ?e :row/d ?d] [$p ?e :row/b ?b]
                      [$p ?e :row/bytes ?bytes]
                      [$p ?e :row/amount ?amount] [$p ?e :row/stamp ?stamp]]
        expected    [(UUID/fromString "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa") -4
                     42 9007199254740993 (float 1.25) 2.5 false
                     (byte-array [0 1 -1]) 1.2500M
                     (Instant/parse "2026-10-20T12:34:56.123456Z")]]
    (is (= "jsonb" (get-in catalog [:columns "nope" :type])))
    (is (thrown? clojure.lang.ExceptionInfo
                 (pg/accept-mapping
                   catalog
                   (assoc-in declaration [:attributes :row/nope] "nope"))))
    (is (QueryKey/equals expected (first (d/q q provider))))
    (doseq [column '[[:row/bytes ?bytes] [:row/amount ?amount] [:row/big ?big]]]
      (let [[a v]    column
            expected (get (zipmap '[:row/bytes :row/amount :row/big]
                                  [(byte-array [0 1 -1]) 1.2500M
                                   9007199254740993])
                          a)
            q        {:find '[?id]
                      :in ['$p [v '...]]
                      :where [['$p '?e a v] ['$p '?e :row/id '?id]]}]
        (is (= 1 (count (d/q q provider [expected]))))))
    (doseq [[attribute values] [[:row/small [-4 40000]]
                                [:row/n [42 3000000000]]]]
      (let [q {:find '[?id]
               :in '[$p [?value ...]]
               :where [['$p '?e attribute '?value] '[$p ?e :row/id ?id]]}]
        (is (= 1 (count (d/q q provider values))))))
    (sql! (str "UPDATE " (table "types") " SET stamp='infinity'"))
    (is (= :query-source/invalid (category #(d/q q provider))))))

(defn data-source
  [checkout]
  (reify
    DataSource
    (getConnection [_] (checkout))
    (getConnection [_ _ _] (checkout))
    (getLoginTimeout [_] 1)
    (setLoginTimeout [_ _])
    (getLogWriter [_] nil)
    (setLogWriter [_ _])
    (getParentLogger [_] (java.util.logging.Logger/getGlobal))
    (unwrap [_ _] (throw (java.sql.SQLException. "Not a wrapper")))
    (isWrapperFor [_ _] false)))

(deftest pooled-connections-are-returned-without-closing-the-pool
  (let [pool     (doto (PGConnectionPoolDataSource.)
                   (.setURL (:jdbc-url *profile*)))
        pooled   (.getPooledConnection pool)
        returns  (atom 0)
        listener (reify
                   ConnectionEventListener
                   (connectionClosed [_ _] (swap! returns inc))
                   (connectionErrorOccurred [_ _]))
        _        (.addConnectionEventListener pooled listener)
        profile  (-> *profile*
                     (dissoc :jdbc-url)
                     (assoc :data-source
                            (data-source #(.getConnection pooled))))
        provider (pg/source *accepted* profile)]
    (try (dotimes [_ 2]
           (is (= 4
                  (count (d/q '[:find ?id :in $p :where [$p ?e :order/id ?id]]
                              provider)))))
         (is (= 2 @returns))
         (with-open [connection (.getConnection pooled)]
           (is (.isValid connection 1)))
         (finally (.close pooled)))))

(deftest timed-out-checkout-closes-a-late-connection
  (let [release  (CountDownLatch. 1)
        entered  (CountDownLatch. 1)
        late     (promise)
        url      (:jdbc-url *profile*)
        pool     (data-source
                   #(do (.countDown entered)
                        (loop []
                          (when-not (try
                                      (.await release 20 TimeUnit/MILLISECONDS)
                                      (catch InterruptedException _ false))
                            (recur)))
                        (let [conn (DriverManager/getConnection url)]
                          (deliver late conn)
                          conn)))
        provider (pg/source *accepted*
                            (-> *profile*
                                (dissoc :jdbc-url)
                                (assoc :data-source pool)))
        ctl      (control/create {:timeout-ms 150})
        request  (request provider ctl)]
    (try (is (= :query/timeout
                (category #(spi/-open-session provider request))))
         (is (zero? (.getCount entered)))
         (is (released? ctl))
         (.countDown release)
         (let [connection (deref late 3000 nil)]
           (is (some? connection))
           (when connection
             (loop [attempt 0]
               (when (and (< attempt 100)
                          (not (.isClosed ^Connection connection)))
                 (Thread/sleep 10)
                 (recur (inc attempt))))
             (is (.isClosed ^Connection connection))))
         (finally (.countDown release) (control/close! ctl)))))

(defn intercepted-connection
  [url prepare]
  (let [connection (DriverManager/getConnection url)]
    (Proxy/newProxyInstance
      (.getClassLoader Connection)
      (into-array Class [Connection])
      (reify
        InvocationHandler
        (invoke [_ _ method args]
          (let [^Method method method
                args (if (= "prepareStatement" (.getName method))
                       (object-array [(prepare (aget ^objects args 0))])
                       args)]
            (try (.invoke method connection args)
                 (catch InvocationTargetException e
                   (throw (.getCause e))))))))))

(deftest bound-join-modes-preserve-batch-ordinals-and-missing-keys
  (let [clauses [{:id 0
                  :kind :pattern
                  :source-symbol '$seed
                  :terms '[[:var ?s] [:const :order/owner] [:var ?owner]]}
                 {:id 1
                  :kind :pattern
                  :source-symbol '$p
                  :terms '[[:var ?p] [:const :order/owner] [:var ?owner]]}
                 {:id 2
                  :kind :pattern
                  :source-symbol '$p
                  :terms '[[:var ?p] [:const :order/status] [:var ?status]]}
                 {:id 3
                  :kind :pattern
                  :source-symbol '$q
                  :terms '[[:var ?q] [:const :order/status] [:var ?status]]}
                 {:id 4
                  :kind :pattern
                  :source-symbol '$q
                  :terms '[[:var ?q] [:const :order/title] [:var ?title]]}
                 {:id 5
                  :kind :predicate
                  :operator :not=
                  :args '[[:var ?title] [:const "excluded"]]}]
        batches [[{:binding-id 19 :values [7]} {:binding-id 4 :values [99]}
                  {:binding-id 25 :values [8]}] [{:binding-id 37 :values [7]}]]]
    (doseq [mode [:dependent :protected-prefix]]
      (let [statements (atom [])
            url        (:jdbc-url *profile*)
            pool       (data-source
                         #(intercepted-connection
                            url
                            (fn [sql] (swap! statements conj sql) sql)))
            provider   (pg/source *accepted*
                                  (-> *profile*
                                      (dissoc :jdbc-url)
                                      (assoc :data-source pool
                                             :bound-join-mode mode)))
            ctl        (control/create)
            req        (request provider ctl)
            session    (spi/-open-session provider req)]
        (try
          (let [descriptor  (spi/-source-info provider)
                planning    (assoc (planning-request provider req clauses [])
                                   :required-vars '#{?title}
                                   :datalevin.query.source/region-sources
                                   (mapv #(hash-map :symbol %
                                                    :descriptor descriptor)
                                         '[$p $q $seed]))
                alternative (some #(when (= #{1 2 3 4} (:covers %)) %)
                                  (:alternatives (spi/-plan-joins provider
                                                                  session
                                                                  planning)))]
            (is (some? alternative))
            (when alternative
              (is (= (= :protected-prefix mode)
                     (.startsWith ^String (:id alternative) "join-prefix-")))
              (doseq [bindings batches]
                (let [cursor   (open provider session req alternative bindings)
                      expected (for [{:keys [binding-id values]} bindings
                                     :let  [owner (first values)]
                                     :when (#{7 8} owner)
                                     title ["Alpha" "βeta"]]
                                 [binding-id [owner title]])]
                  (try (let [{:keys [rows ids]}
                             (consume cursor ctl alternative true)]
                         (is (= (frequencies expected)
                                (frequencies (map vector ids rows)))))
                       (finally (spi/-close-cursor! cursor)))))
              (let [sql (some #(when (.contains ^String % " OFFSET 0") %)
                              @statements)]
                (is (some? sql))
                (when sql
                  (is (= (= :protected-prefix mode)
                         (.contains ^String sql
                                    "dtlv_restricted AS MATERIALIZED")))
                  ;; Count plan fences, not the final row-size fence.
                  (is (= (if (= :protected-prefix mode) 1 2)
                         (count (re-seq #" OFFSET 0(?!\) AS checked)"
                                        sql))))))))
          (finally (spi/-close-session! session) (control/close! ctl)))
        (is (released? ctl))))))

(deftest scalar-aggregates-use-direct-select-while-grouped-results-stay-paged
  (let [statements (atom [])
        url        (:jdbc-url *profile*)
        url        (str url
                        (if (.contains ^String url "?") "&" "?")
                        "defaultRowFetchSize=3")
        pool       (data-source #(intercepted-connection
                                   url
                                   (fn [sql] (swap! statements conj sql) sql)))
        p          (pg/source *accepted*
                              (-> *profile*
                                  (dissoc :jdbc-url)
                                  (assoc :data-source pool)))]
    (is (= #{[3]}
           (set (d/q '[:find (count ?title) :in $p :where
                       [$p ?e :order/title ?title]]
                     p))))
    (is (some #(.startsWith ^String % "WITH matched AS") @statements))
    (is (not-any? #(.startsWith ^String % "DECLARE ") @statements))
    (reset! statements [])
    (is (= #{["paid" 3] ["held" 1]}
           (set (d/q '[:find ?status (count ?e) :in $p :where
                       [$p ?e :order/status ?status]]
                     p))))
    (is (some #(and (.startsWith ^String % "DECLARE ")
                    (.contains ^String % "WITH matched AS"))
              @statements))
    (is (zero? (:live-sessions (pg/statistics p))))))

(deftest bounded-direct-jdbc-queries-force-fetch-size-zero-and-reject-extra-rows
  (let [url     (:jdbc-url *profile*)
        url     (str url
                     (if (.contains ^String url "?") "&" "?")
                     "defaultRowFetchSize=3")
        decoded (atom 0)]
    (with-open [conn (DriverManager/getConnection url)]
      (let [context {:connection conn
                     :profile (jdbc/profile! *profile*)
                     :cancelled (atom false)}
            decode  (fn [^java.sql.ResultSet rs]
                      (is (zero? (.getFetchSize (.getStatement rs))))
                      (swap! decoded inc)
                      (.getInt rs 1))]
        (is (= [1] (jdbc/query! context :fetch "SELECT 1" [] decode 1 0)))
        (reset! decoded 0)
        (is (= :query-source/limit
               (category #(jdbc/query! context
                                       :fetch
                                       "SELECT generate_series(1,2)"
                                       []
                                       decode
                                       1
                                       0))))
        (is (= 1 @decoded))
        (is (= [1] (jdbc/query! context :fetch "SELECT 1" [] decode 1 0)))))))

(deftest cancellation-unblocks-real-jdbc-fetch
  (let [entered     (CountDownLatch. 1)
        url         (:jdbc-url *profile*)
        pool        (data-source
                      #(intercepted-connection
                         url
                         (fn [sql]
                           (if (.startsWith ^String sql "FETCH FORWARD")
                             (do (.countDown entered) "SELECT pg_sleep(30)")
                             sql))))
        provider    (pg/source *accepted*
                               (-> *profile*
                                   (dissoc :jdbc-url)
                                   (assoc :data-source pool)))
        ctl         (control/create)
        request     (request provider ctl)
        session     (spi/-open-session provider request)
        clauses     [{:id 0
                      :kind :pattern
                      :terms '[[:var ?e] [:const :order/title] [:var ?title]]}]
        alternative (first (alternatives provider session request clauses []))
        cursor      (open provider session request alternative nil)
        result      (future (category #(spi/-next-batch! cursor
                                                         {:control ctl
                                                          :max-rows 1
                                                          :max-bytes
                                                          1048576})))]
    (try (is (.await entered 3 TimeUnit/SECONDS))
         (control/cancel! ctl
                          {:error :query-source/cancelled :phase :execution})
         (is (= :query-source/cancelled (deref result 3000 :blocked)))
         (finally (spi/-close-cursor! cursor) (spi/-close-session! session)))
    (is (released? ctl))
    (control/close! ctl)))

(deftest ddl-before-lock-cannot-hide-behind-an-older-catalog-snapshot
  (let [url      (:jdbc-url *profile*)
        changed? (atom false)
        pool     (data-source
                   #(intercepted-connection
                      url
                      (fn [sql]
                        (when (and (.startsWith ^String sql "LOCK TABLE ONLY")
                                   (compare-and-set! changed? false true))
                          (sql! (str "ALTER TABLE "
                                     (table "orders")
                                     " ALTER COLUMN title TYPE varchar(100)")))
                        sql)))
        provider (pg/source *accepted*
                            (-> *profile*
                                (dissoc :jdbc-url)
                                (assoc :data-source pool)))]
    (is (= :query-source/stale-definition
           (category #(d/q '[:find ?title :in $p :where
                             [$p ?e :order/title ?title]]
                           provider))))
    (is @changed?)
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest live-catalog-rejects-duplicate-rows-and-deferrable-keys
  (sql! (str "CREATE TABLE " (table "duplicates") " (id bigint, title text)"))
  (sql! (str "INSERT INTO "
             (table "duplicates")
             " VALUES (1,'first'),(1,'second')"))
  (sql! (str
          "CREATE TABLE "
          (table "deferred")
          " (id bigint PRIMARY KEY DEFERRABLE INITIALLY DEFERRED, title text)"))
  (doseq [name ["duplicates" "deferred"]]
    (is (thrown? clojure.lang.ExceptionInfo
                 (pg/accept-mapping (pg/discover *profile* [*schema* name])
                                    {:source-instance-id unit/source-id
                                     :relation-id :test/invalid
                                     :identity-attribute :row/id
                                     :attributes {:row/title "title"}})))))

(deftest snapshot-loss-does-not-reconnect-or-return-a-prefix
  (let [provider    (source {:fetch-size 1})
        ctl         (control/create)
        request     (request provider ctl)
        session     (spi/-open-session provider request)
        clauses     [{:id 0
                      :kind :pattern
                      :terms '[[:var ?e] [:const :order/title] [:var ?title]]}]
        alternative (first (alternatives provider session request clauses []))
        cursor      (open provider session request alternative nil)]
    (try (let [batch (spi/-next-batch!
                       cursor
                       {:control ctl :max-rows 1 :max-bytes 1048576})
               pid   (first (jdbc/query! (:context session)
                                         :execution
                                         "SELECT pg_backend_pid()"
                                         []
                                         #(.getInt ^java.sql.ResultSet % 1)))]
           (is (= 1 (:row-count batch)))
           (spi/release! (:reservation batch))
           (sql! (str "SELECT pg_terminate_backend(" pid ")"))
           (is (= :query-source/snapshot-lost
                  (category #(spi/-next-batch! cursor
                                               {:control ctl
                                                :max-rows 1
                                                :max-bytes 1048576})))))
         (finally (spi/-close-cursor! cursor) (spi/-close-session! session)))
    (is (released? ctl))
    (control/close! ctl)))

(defn accept-relation
  [name attrs & [options profile]]
  (pg/accept-mapping (pg/discover (or profile *profile*) [*schema* name])
                     (merge {:source-instance-id unit/source-id
                             :relation-id :test/schema
                             :identity-attribute :row/id
                             :attributes attrs}
                            options)))

(deftest boxed-integral-entity-lookups-agree-with-and-without-delegation
  (let [type      (get-in *accepted* [:identity :type])
        canonical (ref/entity-ref type [1])
        q         '[:find (count ?title) . :in $p ?order :where
                    [$p ?order :order/title ?title]]]
    (doseq [coerce      [byte short int long]
            relational? [true false]
            fusion?     [true false]
            :let        [provider (source {:relational? relational?
                                           :fusion? fusion?})
                         entity   (ref/entity-ref type [(coerce 1)])]]
      (is (= 1 (d/q q provider entity))
          (pr-str [(class (coerce 1)) relational? fusion?]))
      (is (= 1
             (d/q {:find '[(count ?title) .]
                   :in '[$p]
                   :where [['$p entity :order/title '?title]]}
                  provider)))
      (is (= #{[canonical 1 "Alpha"]}
             (set (d/q '[:find ?order ?id ?title :in $p ?order
                         :where [$p ?order :order/id ?id]
                         [$p ?order :order/title ?title]]
                       provider
                       entity))))
      (is (nil? (d/q q provider (ref/entity-ref type [(coerce 99)]))))
      (is (zero? (:live-sessions (pg/statistics provider)))))))

(deftest boxed-integral-keys-work-in-composite-captures-and-batches
  (sql! (str "CREATE TABLE "
             (table "integral_composite")
             " (a smallint,b integer,v text,PRIMARY KEY(a,b))"))
  (sql! (str "INSERT INTO "
             (table "integral_composite")
             " VALUES (1,2,'one'),(2,1,'two')"))
  (sql! (str "CREATE VIEW " (table "integral_view")
             " AS SELECT * FROM " (table "integral_composite")))
  (doseq [name        ["integral_composite" "integral_view"]
          :let        [accepted (accept-relation name
                                                 {:row/value "v"}
                                                 (when (= name "integral_view")
                                                   {:key-columns ["a" "b"]}))
                       type     (get-in accepted [:identity :type])
                       expected (ref/entity-ref type [1 2])]
          relational? [true false]
          fusion?     [true false]
          :let        [provider (pg/source accepted
                                           (assoc *profile*
                                                  :relational? relational?
                                                  :fusion? fusion?))]]
    (doseq [coerce [byte short int long]
            :let   [entity (ref/entity-ref type [(coerce 1) (coerce 2)])]]
      (is (= 1
             (d/q '[:find (count ?v) . :in $p ?e :where [$p ?e :row/value ?v]]
                  provider
                  entity)))
      (is (= #{[expected "one"]}
             (set (d/q '[:find ?e ?v :in $p ?e :where [$p ?e :row/value ?v]]
                       provider
                       entity))))
      (is (zero? (:live-sessions (pg/statistics provider)))))
    (let [bindings (mapv #(ref/entity-ref type [(% 1) (% 2)])
                         [byte short int long])]
      (is (= #{[expected "one"]}
             (set (d/q '[:find ?e ?v :in $p [?e ...] :where
                         [$p ?e :row/value ?v]]
                       provider
                       bindings)))))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest count-distinct-agrees-between-delegated-tables-and-captured-views
  (sql!
    (str
      "CREATE TABLE "
      (table "distinct_table")
      (str " (id bigint PRIMARY KEY, g text, amount numeric, payload bytea, "
           "title text)")))
  (sql! (str "INSERT INTO " (table "distinct_table")
             " VALUES " "(1,'a',1.0,decode('00ff','hex'),'repeat'),"
             "(2,'a',1.00,decode('00ff','hex'),'repeat'),"
             "(3,'a',1.0,decode('01','hex'),'different'),"
             "(4,'b',2.0,decode('00ff','hex'),'repeat'),"
             "(5,'b',NULL,NULL,NULL),(6,'b',2.00,decode('','hex'),'repeat')"))
  (sql! (str "CREATE VIEW " (table "distinct_view")
             " AS SELECT * FROM " (table "distinct_table")))
  (sql! (str "CREATE MATERIALIZED VIEW " (table "distinct_materialized")
             " AS SELECT * FROM " (table "distinct_table")))
  (let [attrs    {:row/group "g"
                  :row/amount "amount"
                  :row/payload "payload"
                  :row/title "title"}
        accepted (accept-relation "distinct_table" attrs)
        compiled (mapping/compile-logical-mapping accepted)
        bytes    #(byte-array (map unchecked-byte %))
        facts    (vec (mapcat (fn [[id g amount payload title]]
                                (mapping/project-facts compiled
                                                       [id]
                                                       {:row/group g
                                                        :row/amount amount
                                                        :row/payload payload
                                                        :row/title title}))
                        [[1 "a" 1.0M (bytes [0 255]) "repeat"]
                         [2 "a" 1.00M (bytes [0 255]) "repeat"]
                         [3 "a" 1.0M (bytes [1]) "different"]
                         [4 "b" 2.0M (bytes [0 255]) "repeat"]
                         [5 "b" nil nil nil]
                         [6 "b" 2.00M (bytes []) "repeat"]]))
        queries  ['[:find (count-distinct ?v) :in $p :where
                    [$p _ :row/title ?v]]
                  '[:find (count-distinct ?v) :in $p :where
                    [$p _ :row/amount ?v]]
                  '[:find (count-distinct ?v) :in $p :where
                    [$p _ :row/payload ?v]]
                  '[:find (count ?v) (count-distinct ?v) :with ?e :in $p :where
                    [$p ?e :row/amount ?v]]
                  '[:find ?g (count-distinct ?v) :with ?e :in $p
                    :where [$p ?e :row/group ?g] [$p ?e :row/title ?v]]
                  '[:find ?g (count-distinct ?amount) (count-distinct ?payload)
                    :in $p
                    :where [$p ?e :row/group ?g] [$p ?e :row/amount ?amount]
                    [$p ?e :row/payload ?payload]]
                  '[:find (count-distinct ?v) . :in $p :where
                    [$p _ :row/amount ?v]]
                  '[:find [(count-distinct ?v)] :in $p :where
                    [$p _ :row/amount ?v]]
                  '[:find [(count-distinct ?v) ...] :in $p :where
                    [$p _ :row/amount ?v]]
                  '[:find (count-distinct ?v) :in $p
                    :where [$p ?e :row/id ?id] [$p ?e :row/amount ?v]
                    [(> ?id 100)]]
                  '[:find ?g (count-distinct ?v) :in $p
                    :where [$p ?e :row/group ?g] [$p ?e :row/title ?v]
                    :having [(> (count-distinct ?v) 1)] :order-by
                    [1 :desc ?g :asc] :limit 1]]]
    (is (= #{[2]} (set (d/q (nth queries 0) facts))))
    (is (= #{[2]} (set (d/q (nth queries 1) facts)))
        "native count-distinct equates decimal scales")
    (is (= #{[3]} (set (d/q (nth queries 2) facts)))
        "byte arrays compare by content")
    (doseq [[name relational?] [["distinct_table" true] ["distinct_table" false]
                                ["distinct_view" true]
                                ["distinct_materialized" true]]
            :let [provider
                  (pg/source
                    (if (= name "distinct_table")
                      accepted
                      (accept-relation name attrs {:key-columns ["id"]}))
                    (assoc *profile* :relational? relational?))]]
      (doseq [[index q] (map-indexed vector queries)
              :let      [expected  (d/q q facts)
                         actual    (d/q q provider)
                         normalize (if (#{6 7 8 10} index)
                                     identity
                                     frequencies)]]
        (is (= (normalize expected) (normalize actual))
            (pr-str [name relational? q])))
      (is (= (and (= name "distinct_table")
                  relational?)
             (boolean (relational-plan?
                        (d/explain {:run? false} (first queries) provider)))))
      (is (zero? (:live-sessions (pg/statistics provider)))))))

(deftest captured-views-support-core-ranking-and-having
  (sql! (str "CREATE VIEW " (table "ranked_view")
             " AS SELECT id,title,status,amount FROM " (table "orders")))
  (sql! (str "CREATE MATERIALIZED VIEW " (table "ranked_materialized")
             " AS SELECT id,title,status,amount FROM " (table "orders")))
  (doseq [name ["ranked_view" "ranked_materialized"]
          :let [accepted (accept-relation name
                                          {:row/title "title"
                                           :row/status "status"
                                           :row/amount "amount"}
                                          {:key-columns ["id"]})
                provider (pg/source accepted *profile*)
                ranking  {:find '[?id ?title]
                          :in '[$p]
                          :where '[[$p ?e :row/id ?id]
                                   [$p ?e :row/title ?title]]
                          :order-by '[[?id :desc]]
                          :limit 2}
                spending {:find '[?status (sum ?amount)]
                          :with '[?e]
                          :in '[$p]
                          :where '[[$p ?e :row/status ?status]
                                   [$p ?e :row/amount ?amount]]
                          :having '[[(< (sum ?amount) 25M)]]
                          :order-by '[[1 :desc]]
                          :limit 1}]]
    (is (= [[3 "x'; DROP TABLE orders; --"] [2 "βeta"]] (d/q ranking provider)))
    (is (= [{:id 3 :title "x'; DROP TABLE orders; --"} {:id 2 :title "βeta"}]
           (d/q (assoc ranking :keys '[id title]) provider)))
    (is (= [["paid" 20.5000M]] (d/q spending provider))
        "HAVING excludes the highest spending group before applying limit")
    (let [plan (d/explain {:run? false} spending provider)]
      (is (zero? (read-rows plan)))
      (is (not (relational-plan? plan))))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest column-level-select-grants-authorize-mapped-reads
  (let [role    (str "federation_columns_"
                     (.replace (str (random-uuid)) "-" ""))
        quoted  (jdbc/identifier role)
        profile (assoc *profile* :role role)
        query   '[:find ?id ?title :in $p :where [$p ?e :row/id ?id]
                  [$p ?e :row/title ?title]]]
    (sql! (str "CREATE ROLE " quoted " NOLOGIN"))
    (try
      (sql! (str "GRANT USAGE ON SCHEMA " (jdbc/identifier *schema*)
                 " TO " quoted))
      (sql! (str "GRANT SELECT(id,title) ON " (table "orders") " TO " quoted))
      (with-open [connection (DriverManager/getConnection (:jdbc-url *profile*))
                  stmt       (.createStatement connection)]
        (.execute stmt (str "SET ROLE " quoted))
        (with-open [rs (.executeQuery
                         stmt
                         (str "SELECT id,title FROM ONLY "
                              (table "orders")
                              " WHERE title IS NOT NULL ORDER BY id"))]
          (is (= [1 2 3]
                 (loop [out []]
                   (if (.next rs) (recur (conj out (.getLong rs 1))) out))))))
      (let [provider
            (pg/source
              (accept-relation "orders" {:row/title "title"} nil profile)
              profile)]
        (is (= #{[1 "Alpha"] [2 "βeta"] [3 "x'; DROP TABLE orders; --"]}
               (set (d/q query provider))))
        (is (= #{[2 "βeta"]}
               (set (d/q '[:find ?id ?title :in $p [?id ...]
                           :where [$p ?e :row/id ?id] [$p ?e :row/title ?title]]
                         provider
                         [2 99]))))
        (is (= [[3 "x'; DROP TABLE orders; --"] [2 "βeta"]]
               (d/q {:find '[?id ?title]
                     :in '[$p]
                     :where '[[$p ?e :row/id ?id] [$p ?e :row/title ?title]]
                     :order-by '[[?id :desc]]
                     :limit 2}
                    provider)))
        (is (zero? (:live-sessions (pg/statistics provider)))))
      (let [checkouts  (atom 0)
            db         *db*
            url        (:jdbc-url *profile*)
            update-sql (str "UPDATE "
                            (table "orders")
                            " SET title='after' WHERE id=1")
            pool       (data-source #(do (when (= 2 (swap! checkouts inc))
                                           (with-open [stmt (.createStatement
                                                              ^Connection db)]
                                             (.execute stmt update-sql)))
                                         (DriverManager/getConnection url)))
            provider   (pg/source (accept-relation "orders"
                                                   {:row/title "title"}
                                                   nil
                                                   profile)
                                  (-> profile
                                      (dissoc :jdbc-url)
                                      (assoc :data-source pool)))]
        ;; Fresh catalog verification must preserve the ordinary data
        ;; snapshot.
        (is (contains? (set (d/q query provider)) [1 "Alpha"]))
        (is (= 2 @checkouts))
        (is (zero? (:live-sessions (pg/statistics provider)))))
      (let [unreadable
            (pg/source (accept-relation "orders" {:row/note "note"} nil profile)
                       profile)]
        (is (= :query-source/unauthorized
               (category #(d/q '[:find ?v :in $p :where [$p _ :row/note ?v]]
                               unreadable)))))
      (finally (sql! (str "DROP OWNED BY " quoted))
               (sql! (str "DROP ROLE " quoted))))))

(deftest column-grants-cover-captured-relations-and-security-invoker-views
  (sql!
    (str
      "CREATE TABLE "
      (table "column_parent")
      " (id bigint PRIMARY KEY,title text,secret text) PARTITION BY RANGE(id)"))
  (sql! (str "CREATE TABLE "
             (table "column_child")
             " PARTITION OF "
             (table "column_parent")
             " FOR VALUES FROM (0) TO (10)"))
  (sql! (str "INSERT INTO "
             (table "column_parent")
             " VALUES (1,'visible','private')"))
  (sql!
    (str
      "CREATE VIEW " (table "column_view")
      (str " WITH (security_invoker=true) AS SELECT id,title,'private'::text "
           "AS secret FROM ")
      (table "column_parent")))
  (sql! (str "CREATE MATERIALIZED VIEW " (table "column_materialized")
             " AS SELECT id,title,secret FROM " (table "column_parent")))
  (sql! (str "CREATE TABLE "
             (table "column_rls")
             " (id bigint PRIMARY KEY,title text,tenant text)"))
  (sql! (str "INSERT INTO "
             (table "column_rls")
             " VALUES (1,'visible','a'),(2,'hidden','b')"))
  (sql! (str "ALTER TABLE " (table "column_rls") " ENABLE ROW LEVEL SECURITY"))
  (sql! (str "CREATE POLICY tenant ON "
             (table "column_rls")
             " USING (tenant=current_setting('app.tenant'))"))
  (let [role    (str "federation_captured_columns_"
                     (.replace (str (random-uuid)) "-" ""))
        quoted  (jdbc/identifier role)
        profile (assoc *profile*
                       :role role
                       :session-settings {"app.tenant" "a"})]
    (sql! (str "CREATE ROLE " quoted " NOLOGIN"))
    (try (sql! (str "GRANT USAGE ON SCHEMA " (jdbc/identifier *schema*)
                    " TO " quoted))
         (doseq [name ["column_parent" "column_view" "column_materialized"
                       "column_rls"]]
           (sql! (str "GRANT SELECT(id,title) ON " (table name) " TO " quoted)))
         (doseq [name ["column_parent" "column_view" "column_materialized"
                       "column_rls"]]
           (let [accepted (accept-relation
                            name
                            {:row/title "title"}
                            (when (#{"column_view" "column_materialized"} name)
                              {:key-columns ["id"]})
                            profile)
                 provider (pg/source accepted profile)]
             (is (= #{[1 "visible"]}
                    (set (d/q '[:find ?id ?v :in $p :where [$p ?e :row/id ?id]
                                [$p ?e :row/title ?v]]
                              provider)))
                 name)
             (is (zero? (:live-sessions (pg/statistics provider))))))
         (finally (sql! (str "DROP OWNED BY " quoted))
                  (sql! (str "DROP ROLE " quoted))))))

(deftest column-lock-fallback-detects-schema-and-column-identity-races
  (let [role   (str "federation_column_race_"
                    (.replace (str (random-uuid)) "-" ""))
        quoted (jdbc/identifier role)
        url    (:jdbc-url *profile*)]
    (sql! (str "CREATE ROLE " quoted " NOLOGIN"))
    (try
      (sql! (str "GRANT USAGE ON SCHEMA " (jdbc/identifier *schema*)
                 " TO " quoted))
      (doseq [change [:typmod :rewrite :ordinal]]
        (let [a-name (str "a_" (name change))
              z-name (str "z_" (name change))]
          (doseq [name [a-name z-name]]
            (sql! (str "CREATE TABLE "
                       (table name)
                       " (id bigint PRIMARY KEY,title varchar(100))"))
            (sql! (str "INSERT INTO " (table name) " VALUES (1,'before')"))
            (sql! (str "GRANT SELECT(id,title) ON " (table name)
                       " TO " quoted)))
          (let
            [base-profile (assoc *profile* :role role)
             a (accept-relation a-name
                                {:row/title "title"}
                                {:relation-id (keyword "test" a-name)}
                                base-profile)
             z (accept-relation z-name
                                {:row/title "title"}
                                {:relation-id (keyword "test" z-name)}
                                base-profile)
             changed? (atom false)
             connections (atom [])
             target (str "SELECT \"id\",\"title\" FROM ONLY "
                         (table z-name)
                         " LIMIT 0")
             pool
             (data-source
               #(let
                  [connection
                   (intercepted-connection
                     url
                     (fn [sql]
                       (when (and (= sql target)
                                  (compare-and-set! changed? false true))
                         (case change
                           :typmod
                           (sql! (str "ALTER TABLE "
                                      (table z-name)
                                      " ALTER COLUMN title TYPE varchar(200)"))
                           :rewrite
                           (sql! (str
                                   "ALTER TABLE "
                                   (table z-name)
                                   " ALTER COLUMN title TYPE bigint USING 7"))
                           :ordinal
                           (do
                             (sql! (str "ALTER TABLE "
                                        (table z-name)
                                        " DROP COLUMN title"))
                             (sql!
                               (str
                                 "ALTER TABLE "
                                 (table z-name)
                                 (str " ADD COLUMN title varchar(100) DEFAULT "
                                      "'after'")))
                             (sql! (str "GRANT SELECT(title) ON " (table z-name)
                                        " TO " quoted)))))
                       sql))]
                  (swap! connections conj connection)
                  connection))

             profile (-> base-profile
                         (dissoc :jdbc-url)
                         (assoc :data-source pool))
             a (pg/source a profile)
             z (pg/source z profile)
             query '[:find ?v :in $a $z :where [$a _ :row/title _]
                     [$z _ :row/title ?v]]]
            (is (= (if (= change :typmod)
                     :query-source/stale-definition
                     :query-source/snapshot-lost)
                   (category #(d/q query a z)))
                (str change))
            (is @changed?)
            (is (every? #(.isClosed ^Connection %) @connections))
            (is (zero? (:live-sessions (pg/statistics a))))
            (is (zero? (:live-sessions (pg/statistics z)))))))
      (finally (sql! (str "DROP OWNED BY " quoted))
               (sql! (str "DROP ROLE " quoted))))))

(deftest captured-column-readers-reuse-one-pooled-connection
  (sql!
    (str
      "CREATE VIEW "
      (table "pooled_columns")
      (str " AS SELECT 1::bigint AS id,'visible'::text AS "
           "title,'private'::text AS secret")))
  (let [role      (str "federation_pooled_columns_"
                       (.replace (str (random-uuid)) "-" ""))
        quoted    (jdbc/identifier role)
        checkouts (atom 0)
        returns   (atom 0)
        pool      (doto (PGConnectionPoolDataSource.)
                    (.setURL (:jdbc-url *profile*)))
        pooled    (.getPooledConnection pool)
        listener  (reify
                    ConnectionEventListener
                    (connectionClosed [_ _] (swap! returns inc))
                    (connectionErrorOccurred [_ _]))
        _         (.addConnectionEventListener pooled listener)]
    (sql! (str "CREATE ROLE " quoted " NOLOGIN"))
    (try (sql! (str "GRANT USAGE ON SCHEMA " (jdbc/identifier *schema*)
                    " TO " quoted))
         (sql! (str "GRANT SELECT(id,title) ON " (table "pooled_columns")
                    " TO " quoted))
         (let [base-profile (assoc *profile* :role role)
               accepted     (accept-relation "pooled_columns"
                                             {:row/title "title"}
                                             {:key-columns ["id"]}
                                             base-profile)
               profile      (-> base-profile
                                (dissoc :jdbc-url)
                                (assoc :data-source
                                       (data-source #(do (swap! checkouts inc)
                                                         (.getConnection
                                                           pooled)))))
               provider     (pg/source accepted profile)]
           (is (= #{[1 "visible"]}
                  (set (d/q '[:find ?id ?v :in $p :where [$p ?e :row/id ?id]
                              [$p ?e :row/title ?v]]
                            provider))))
           (is (= 1 @checkouts))
           (is (= 1 @returns))
           (is (zero? (:live-sessions (pg/statistics provider)))))
         (finally (.close pooled)
                  (sql! (str "DROP OWNED BY " quoted))
                  (sql! (str "DROP ROLE " quoted))))))

(deftest temporal-columns-preserve-calendar-offset-and-interval-fields
  (sql!
    (str
      "CREATE TABLE "
      (table "calendar")
      (str " (id date PRIMARY KEY, stamp timestamp, clock time, zoned timetz, "
           "span interval)")))
  (sql!
    (str
      "INSERT INTO " (table "calendar")
      " VALUES "
      (str "('2024-02-29','1969-12-31 "
           "23:59:59.123456','12:34:56.123456','12:34:56.123456+05:45',")
      "interval '1 year -2 months 3 days -04:05:06.123456'),"
      "('2024-03-01',NULL,NULL,NULL,NULL)"))
  (let [accepted (accept-relation "calendar"
                                  {:row/stamp "stamp"
                                   :row/clock "clock"
                                   :row/zoned "zoned"
                                   :row/span "span"})
        provider (pg/source accepted *profile*)
        q        '[:find ?id ?stamp ?clock ?zoned ?span :in $p :where
                   [$p ?e :row/id ?id] [$p ?e :row/stamp ?stamp]
                   [$p ?e :row/clock ?clock]
                   [$p ?e :row/zoned ?zoned] [$p ?e :row/span ?span]]
        id       (java.time.LocalDate/parse "2024-02-29")
        entity   (ref/entity-ref (get-in accepted [:identity :type]) [id])]
    (is (= #{[id (java.time.LocalDateTime/parse "1969-12-31T23:59:59.123456")
              (java.time.LocalTime/parse "12:34:56.123456")
              (java.time.OffsetTime/parse "12:34:56.123456+05:45")
              {:months 10 :days 3 :microseconds -14706123456}]}
           (set (d/q q provider))))
    (is (= #{[id]}
           (set (d/q '[:find ?id :in $p :where [$p ?e :row/id ?id]
                       [$p ?e :row/span _]]
                     provider))))
    (is (= [id] (ref/key-tuple (ref/decode (ref/encode entity)))))
    (is (= #{[id]}
           (set (d/q '[:find ?id :in $p ?e :where [$p ?e :row/id ?id]]
                     provider
                     entity))))
    (is (= #{[id]}
           (set (d/q '[:find ?id :in $p ?bound :where [$p ?e :row/id ?id]
                       [(< ?id ?bound)]]
                     provider
                     (java.time.LocalDate/parse "2024-03-01")))))
    (is (= #{[id]}
           (set (d/q '[:find ?id :in $p ?bound :where [$p ?e :row/id ?id]
                       [$p ?e :row/stamp ?v] [(< ?v ?bound)]]
                     provider
                     (java.time.LocalDateTime/parse
                       "1969-12-31T23:59:59.123456001")))))
    (is (empty? (d/q '[:find ?id :in $p [?z ...] :where [$p ?e :row/id ?id]
                       [$p ?e :row/zoned ?z]]
                     provider
                     [(java.time.OffsetTime/parse "12:34:56+18:00")])))
    (is (= accepted (read-string (pr-str accepted))))))

(deftest timestamp-windows-delegate-grouped-counts-at-microsecond-boundaries
  (sql! (str "CREATE TABLE "
             (table "events")
             " (id bigint PRIMARY KEY, stamp timestamp, category bigint)"))
  (sql!
    (str
      "INSERT INTO "
      (table "events")
      " VALUES "
      "(1,'2024-03-10 02:00:00.000000',7),(2,'2024-03-10 02:00:00.000001',7),"
      (str "(3,'2024-03-10 02:00:00.000002',8),(4,'2024-03-10 "
           "02:00:00.000003',8),(5,NULL,8)")))
  (let [accepted  (accept-relation "events"
                                   {:row/stamp "stamp"
                                    :row/category "category"})
        provider  (pg/source accepted *profile*)
        lo        (LocalDateTime/parse "2024-03-10T02:00:00.000000001")
        hi        (LocalDateTime/parse "2024-03-10T02:00:00.000002001")
        q         '{:find [?category (count ?e)]
                    :in [$p ?lo ?hi]
                    :where [[$p ?e :row/stamp ?stamp] [(>= ?stamp ?lo)]
                            [(< ?stamp ?hi)] [$p ?e :row/category ?category]]}
        constants (assoc q
                         :in '[$p]
                         :where (assoc (:where q)
                                       1 [(list '>= '?stamp lo)]
                                       2 [(list '> hi '?stamp)]))]
    (doseq [[query args] [[q [lo hi]] [constants []]]]
      (is (relational-plan?
            (apply d/explain {:run? false} query provider args)))
      (is (= #{[7 1] [8 1]} (set (apply d/q query provider args)))))
    (sql! (str "INSERT INTO " (table "events") " VALUES (6,'infinity',8)"))
    (let [q '{:find [?category (count ?e)]
              :in [$p]
              :where [[$p ?e :row/stamp ?stamp]
                      [$p ?e :row/category ?category]]}]
      (is (relational-plan? (d/explain {:run? false} q provider)))
      (is (= :query-source/invalid (category #(d/q q provider)))))))

(deftest temporal-sentinels-fail-without-silent-conversion
  (doseq [[type literal] [["date" "infinity"] ["timestamp" "-infinity"]
                          ["time" "24:00:00"] ["timetz" "24:00:00+00"]]]
    (sql! (str "CREATE TABLE "
               (table "sentinel")
               " (id bigint PRIMARY KEY, v "
               type
               ")"))
    (try (sql!
           (str "INSERT INTO " (table "sentinel") " VALUES (1,'" literal "')"))
         (let [provider (pg/source (accept-relation "sentinel" {:row/value "v"})
                                   *profile*)]
           (is (= :query-source/invalid
                  (category #(d/q '[:find ?v :in $p :where [$p _ :row/value ?v]]
                                  provider))))
           (is (= :query-source/invalid
                  (category #(d/q '[:find ?id :in $p :where [$p ?e :row/id ?id]
                                    [$p ?e :row/value _]]
                                  provider))))
           (is (zero? (:live-sessions (pg/statistics provider)))))
         (finally (sql! (str "DROP TABLE " (table "sentinel")))))))

(deftest enum-labels-and-batched-lookups-use-catalog-types
  ;; A user enum may have the same name as a built-in type.
  (sql! (str "CREATE TYPE "
             (table "int8")
             " AS ENUM ('paid','βeta','x''quote',E'control\\001label')"))
  (sql! (str "CREATE TABLE "
             (table "enum_rows")
             " (id "
             (table "int8")
             " PRIMARY KEY, v "
             (table "int8")
             ")"))
  (sql! (str "INSERT INTO "
             (table "enum_rows")
             " VALUES ('paid','βeta'),('x''quote','paid')"))
  (let [accepted (accept-relation "enum_rows" {:row/value "v"})
        provider (pg/source accepted *profile*)
        q        '[:find ?id ?v :in $p :where [$p ?e :row/id ?id]
                   [$p ?e :row/value ?v]]]
    (is (= ["paid" "βeta" "x'quote" "control\u0001label"]
           (get-in accepted [:requirements :columns "v" :enum :labels])))
    (is (= #{["paid" "βeta"] ["x'quote" "paid"]} (set (d/q q provider))))
    (is (= #{["paid"]}
           (set (d/q '[:find ?id :in $p [?v ...] :where
                       [$p ?e :row/id ?id] [$p ?e :row/value ?v]]
                     provider
                     ["βeta" "missing"]))))
    (is (= #{["paid"]}
           (set (d/q '[:find ?id :in $p :where [$p ?e :row/id ?id]
                       [$p ?e :row/value "βeta"]]
                     provider))))
    (sql! (str "ALTER TYPE " (table "int8") " ADD VALUE 'new'"))
    (is (= :query-source/stale-definition (category #(d/q q provider))))))

(deftest partitioned-parent-reads-all-children-with-composite-temporal-identity
  (sql!
    (str
      "CREATE TABLE "
      (table "events")
      (str " (day date, id bigint, title text, PRIMARY KEY(day,id)) PARTITION "
           "BY RANGE(day)")))
  (doseq [[name start end] [["early" "2024-01-01" "2025-01-01"]
                            ["late" "2025-01-01" "2026-01-01"]]]
    (sql! (str "CREATE TABLE "
               (table name)
               " PARTITION OF "
               (table "events")
               " FOR VALUES FROM ('"
               start
               "') TO ('"
               end
               "')")))
  (sql! (str "INSERT INTO "
             (table "events")
             " VALUES ('2024-02-29',1,'early'),('2025-02-28',1,'late')"))
  (let [provider (pg/source (accept-relation "events" {:row/title "title"})
                            *profile*)
        q        '[:find ?id ?title :in $p :where [$p ?e :row/id ?id]
                   [$p ?e :row/title ?title]]]
    (is (= #{[[(java.time.LocalDate/parse "2024-02-29") 1] "early"]
             [[(java.time.LocalDate/parse "2025-02-28") 1] "late"]}
           (set (d/q q provider))))
    (is (not (relational-plan? (d/explain {:run? true} q provider)))))
  (sql! (str "CREATE TABLE "
             (table "no_key")
             " (id bigint) PARTITION BY RANGE(id)"))
  (is (= :query-source/invalid (category #(accept-relation "no_key" {})))))

(defn replay-captured
  [provider mutate]
  (let [ctl     (control/create)
        request (request provider ctl)
        session (spi/-open-session provider request)
        clauses [{:id 0
                  :kind :pattern
                  :terms '[[:var ?e] [:const :row/value] [:var ?v]]}]]
    (try (let [alt    (first (alternatives provider session request clauses []))
               read!  (fn []
                        (let [cursor (open provider session request alt nil)]
                          (try (:rows (consume cursor ctl alt false))
                               (finally (spi/-close-cursor! cursor)))))
               before (read!)]
           (mutate)
           (is (= before (read!)))
           (is (seq before)))
         (finally (spi/-close-session! session)))
    (is (released? ctl))
    (control/close! ctl)))

(deftest views-validate-declared-keys-and-freeze-volatile-results
  (sql! (str "CREATE VIEW " (table "report")
             " AS SELECT id, random() AS v FROM " (table "orders")))
  (is (= :query-source/invalid
         (category #(accept-relation "report" {:row/value "v"}))))
  (let [accepted (accept-relation "report"
                                  {:row/value "v"}
                                  {:key-columns ["id"]})
        provider (pg/source accepted *profile*)]
    (is (= accepted (read-string (pr-str accepted))))
    (replay-captured
      provider
      #(sql! (str "INSERT INTO " (table "orders") " (id) VALUES (5)")))
    (sql! (str "CREATE OR REPLACE VIEW " (table "report")
               " AS SELECT id, random()+1 AS v FROM " (table "orders")))
    (is (= :query-source/stale-definition
           (category #(d/q '[:find ?v :in $p :where [$p _ :row/value ?v]]
                           provider)))))
  (doseq [[name select]
          [["duplicate_keys"
            "SELECT 1::bigint AS id, 'v'::text AS v FROM generate_series(1,2)"]
           ["null_keys" "SELECT NULL::bigint AS id, 'v'::text AS v"]]]
    (sql! (str "CREATE VIEW " (table name) " AS " select))
    (let [provider (pg/source (accept-relation name
                                               {:row/value "v"}
                                               {:key-columns ["id"]})
                              *profile*)]
      (is (= :query-source/invalid
             (category #(d/q '[:find ?v :in $p :where [$p _ :row/value ?v]]
                             provider))))
      (is (zero? (:live-sessions (pg/statistics provider))))))
  (sql! (str "CREATE MATERIALIZED VIEW " (table "materialized")
             " AS SELECT id, title AS v FROM " (table "orders")))
  (is (= 3
         (count (d/q '[:find ?v :in $p :where [$p _ :row/value ?v]]
                     (pg/source (accept-relation "materialized"
                                                 {:row/value "v"}
                                                 {:key-columns ["id"]})
                                *profile*))))))

(deftest captured-relations-and-size-markers-respect-retention-limits
  (sql!
    (str
      "CREATE VIEW "
      (table "large_report")
      (str " AS SELECT i::bigint AS id, repeat('x',1000) AS v FROM "
           "generate_series(1,5000) i")))
  (let [accepted
        (accept-relation "large_report" {:row/value "v"} {:key-columns ["id"]})]
    (doseq [options [{:max-row-bytes 100} {}]]
      (let [provider (pg/source accepted (merge *profile* options))
            ctl      (control/create {:limits {:retained-bytes
                                               (* 16 1024 1024)}})]
        (is (= :query-source/limit
               (category #(spi/-open-session provider (request provider ctl)))))
        (is (released? ctl))
        (is (zero? (:live-sessions (pg/statistics provider))))
        (control/close! ctl)))))

(deftest materialized-view-locking-cannot-pin-a-snapshot-before-table-locks
  ;; This name sorts before orders, reproducing the former interleaved
  ;; loop.
  (sql! (str "CREATE MATERIALIZED VIEW "
             (table "a_snapshot")
             " AS SELECT 1::bigint AS id,'anchor'::text AS v"))
  (let [accepted
        (accept-relation "a_snapshot" {:anchor/value "v"} {:key-columns ["id"]})

        query '[:find ?id ?amount :in $m $p
                :where [$m _ :anchor/value _] [$p ?e :order/id ?id]
                [$p ?e :order/amount ?amount]]
        changed? (atom false)
        connections (atom [])
        url (:jdbc-url *profile*)
        pool (data-source
               #(let [connection
                      (intercepted-connection
                        url
                        (fn [sql]
                          (when (and (.startsWith ^String sql "LOCK TABLE ONLY")
                                     (compare-and-set! changed? false true))
                            ;; A separate connection commits a physical
                            ;; rewrite
                            ;; just before acquisition locks the ordinary
                            ;; table.
                            (sql! (str
                                    "ALTER TABLE "
                                    (table "orders")
                                    " ALTER COLUMN amount TYPE numeric(20,2)")))
                          sql))]
                  (swap! connections conj connection)
                  connection))
        profile (-> *profile*
                    (dissoc :jdbc-url)
                    (assoc :data-source pool))
        materialized (pg/source accepted profile)
        ordinary (pg/source *accepted* profile)]
    (is (= 3 (count (d/q query (pg/source accepted *profile*) (source)))))
    (is (= {:error :query-source/stale-definition}
           (try {:rows (d/q query materialized ordinary)}
                (catch clojure.lang.ExceptionInfo e
                  (select-keys (ex-data e) [:error])))))
    (is @changed?)
    (is (every? #(.isClosed ^Connection %) @connections))
    (is (zero? (:live-sessions (pg/statistics materialized))))
    (is (zero? (:live-sessions (pg/statistics ordinary))))))

(deftest
  materialized-refreshes-between-acquisition-locks-invalidate-the-snapshot
  (sql! (str "CREATE MATERIALIZED VIEW "
             (table "a_snapshot")
             " AS SELECT 1::bigint AS id,'anchor'::text AS v"))
  (sql! (str "CREATE MATERIALIZED VIEW " (table "b_snapshot")
             " AS SELECT id,title AS v FROM " (table "orders")))
  (sql! (str "CREATE UNIQUE INDEX ON " (table "b_snapshot") " (id)"))
  (sql! (str "CREATE VIEW " (table "z_report")
             " AS SELECT * FROM " (table "b_snapshot")))
  (let [anchor (accept-relation "a_snapshot"
                                {:anchor/value "v"}
                                {:key-columns ["id"] :relation-id :test/anchor})
        query  '[:find ?id ?v :in $a $b
                 :where [$a _ :anchor/value _] [$b ?e :row/id ?id]
                 [$b ?e :row/value ?v]]
        url    (:jdbc-url *profile*)]
    (doseq [name   ["b_snapshot" "z_report"]
            moment [:before-snapshot :between-locks :concurrent-refresh]]
      (let [accepted    (accept-relation name
                                         {:row/value "v"}
                                         {:key-columns ["id"]
                                          :relation-id (keyword "test" name)})
            changed?    (atom false)
            connections (atom [])
            target      (str "SELECT 1 FROM "
                             (table (if (= moment :before-snapshot)
                                      "a_snapshot"
                                      name))
                             " LIMIT 0")
            pool        (data-source
                          #(let [connection
                                 (intercepted-connection
                                   url
                                   (fn [sql]
                                     (when (and (= sql target)
                                                (compare-and-set! changed?
                                                                  false
                                                                  true))
                                       (when (= moment :concurrent-refresh)
                                         (sql! (str "UPDATE "
                                                    (table "orders")
                                                    " SET title='concurrent-"
                                                    name
                                                    "' WHERE id=1")))
                                       (sql! (str "REFRESH MATERIALIZED VIEW "
                                                  (when (= moment
                                                           :concurrent-refresh)
                                                    "CONCURRENTLY ")
                                                  (table "b_snapshot"))))
                                     sql))]
                             (swap! connections conj connection)
                             connection))
            profile     (-> *profile*
                            (dissoc :jdbc-url)
                            (assoc :data-source pool))
            a           (pg/source anchor profile)
            b           (pg/source accepted profile)
            expected    (d/q query
                             (pg/source anchor *profile*)
                             (pg/source accepted *profile*))
            outcome     (try {:rows (d/q query a b)}
                             (catch clojure.lang.ExceptionInfo e
                               (select-keys (ex-data e) [:error])))]
        (if (= moment :between-locks)
          (is (= {:error :query-source/snapshot-lost} outcome)
              (str name " " moment))
          (is (= {:rows expected} outcome) (str name " " moment)))
        (is @changed?)
        (is (every? #(.isClosed ^Connection %) @connections))
        (is (zero? (:live-sessions (pg/statistics a))))
        (is (zero? (:live-sessions (pg/statistics b))))))))

(deftest catalog-backed-views-do-not-treat-mapped-files-as-rewrites
  (sql!
    (str
      "CREATE VIEW " (table "catalog_report")
      (str " AS SELECT oid::bigint AS id,relname::text AS v FROM "
           "pg_catalog.pg_class WHERE oid=")
      (get-in *accepted* [:requirements :oid])))
  (let [provider (pg/source (accept-relation "catalog_report"
                                             {:row/value "v"}
                                             {:key-columns ["id"]})
                            *profile*)]
    (is (= #{["orders"]}
           (set (d/q '[:find ?v :in $p :where [$p _ :row/value ?v]] provider))))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest rls-enforces-role-settings-and-snapshot-scope
  (let [role    (str "federation_rls_" (.replace (str (random-uuid)) "-" ""))
        quoted  (jdbc/identifier role)
        profile (assoc *profile*
                       :role role
                       :session-settings {"app.tenant" "a"})
        q       '[:find ?v :in $p :where [$p _ :row/value ?v]]]
    (sql! (str "CREATE ROLE " quoted " NOLOGIN"))
    (try
      (sql! (str "CREATE TABLE "
                 (table "tenants")
                 " (id bigint PRIMARY KEY, tenant text, v text)"))
      (sql! (str "INSERT INTO "
                 (table "tenants")
                 " VALUES (1,'a','A'),(2,'b','B')"))
      (sql! (str "ALTER TABLE " (table "tenants") " ENABLE ROW LEVEL SECURITY"))
      (sql! (str "CREATE POLICY tenant_read ON "
                 (table "tenants")
                 " USING (tenant=current_setting('app.tenant'))"))
      (sql! (str "GRANT USAGE ON SCHEMA " (jdbc/identifier *schema*)
                 " TO " quoted))
      (sql! (str "GRANT SELECT ON " (table "tenants") " TO " quoted))
      (is (= :query-source/invalid
             (category #(accept-relation "tenants" {:row/value "v"}))))
      (let [accepted      (accept-relation "tenants"
                                           {:row/value "v"}
                                           nil
                                           profile)
            provider      (pg/source accepted profile)
            other-profile (assoc profile :session-settings {"app.tenant" "b"})
            other         (accept-relation "tenants"
                                           {:row/value "v"}
                                           nil
                                           other-profile)]
        (is (= #{["A"]} (set (d/q q provider))))
        (doseq [[name options expected]
                [["owner_view" "" #{["A"] ["B"]}]
                 ["invoker_view" " WITH (security_invoker=true)" #{["A"]}]]]
          (sql! (str "CREATE VIEW "
                     (table name)
                     options
                     " AS SELECT id,v FROM "
                     (table "tenants")))
          (sql! (str "GRANT SELECT ON " (table name) " TO " quoted))
          (let [view (accept-relation name
                                      {:row/value "v"}
                                      {:key-columns ["id"]}
                                      profile)]
            (is (= expected (set (d/q q (pg/source view profile)))))))
        (let [literal-profile (assoc profile
                                     :session-settings
                                     {"app.tenant" "a'; RESET ROLE; --"})
              literal         (accept-relation "tenants"
                                               {:row/value "v"}
                                               nil
                                               literal-profile)]
          (is (empty? (d/q q (pg/source literal literal-profile)))))
        (is (= #{["B"]} (set (d/q q (pg/source other other-profile)))))
        (is (not= (get-in accepted [:identity :type])
                  (get-in other [:identity :type])))
        (is (not (.contains (pr-str accepted) "\"app.tenant\" \"a\"")))
        (is (= :query-source/unauthorized
               (category #(d/q q (pg/source accepted other-profile)))))
        (is (= :query-source/unauthorized
               (category #(d/q q (pg/source accepted *profile*)))))
        (replay-captured provider
                         #(sql! (str "UPDATE "
                                     (table "tenants")
                                     " SET v='changed' WHERE tenant='a'")))
        (sql! (str "ALTER POLICY tenant_read ON "
                   (table "tenants")
                   " USING (false)"))
        (is (= :query-source/stale-definition (category #(d/q q provider)))))
      (let [accepted (accept-relation "tenants" {:row/value "v"} nil profile)]
        (is (empty? (d/q q (pg/source accepted profile)))))
      (finally (sql! (str "DROP OWNED BY " quoted))
               (sql! (str "DROP ROLE " quoted))))))

(defn rls-authorization-fixture!
  [{:keys [function? view? columns?]} f]
  (let [role         (str "federation_authorization_"
                          (.replace (str (random-uuid)) "-" ""))
        group        (str role "_other")
        quoted       (jdbc/identifier role)
        quoted-group (jdbc/identifier group)
        profile      (assoc *profile* :role role)]
    (sql! (str "CREATE ROLE " quoted " NOLOGIN INHERIT"))
    (sql! (str "CREATE ROLE " quoted-group " NOLOGIN"))
    (try
      (sql! (str "CREATE TABLE "
                 (table "authorization_rows")
                 " (id bigint PRIMARY KEY,tenant text,v text)"))
      (sql! (str "INSERT INTO "
                 (table "authorization_rows")
                 " VALUES (1,'a','A'),(2,'b','B')"))
      (sql! (str "ALTER TABLE "
                 (table "authorization_rows")
                 " ENABLE ROW LEVEL SECURITY"))
      (when function?
        (sql!
          (str
            "CREATE FUNCTION "
            (table "authorization_tenant")
            (str "(t text) RETURNS boolean LANGUAGE sql STABLE AS $$ SELECT "
                 "t='a' $$"))))
      (sql! (str "CREATE POLICY tenant_a ON "
                 (table "authorization_rows")
                 " TO "
                 quoted
                 " USING ("
                 (if function?
                   (str (table "authorization_tenant") "(tenant)")
                   "tenant='a'")
                 ")"))
      (sql! (str "CREATE POLICY tenant_b ON "
                 (table "authorization_rows")
                 " TO "
                 quoted-group
                 " USING (tenant='b')"))
      (sql! (str "GRANT USAGE ON SCHEMA " (jdbc/identifier *schema*)
                 " TO " quoted))
      (sql! (str "GRANT " (if columns? "SELECT(id,v)" "SELECT")
                 " ON " (table "authorization_rows")
                 " TO " quoted))
      (when view?
        (sql! (str "CREATE VIEW " (table "authorization_view")
                   " WITH (security_invoker=true) AS SELECT id,v FROM "
                   (table "authorization_rows")))
        (sql! (str "GRANT SELECT ON " (table "authorization_view")
                   " TO " quoted)))
      (let [accepted (accept-relation
                       (if view? "authorization_view" "authorization_rows")
                       {:row/value "v"}
                       (when view? {:key-columns ["id"]})
                       profile)]
        (f {:role quoted
            :group quoted-group
            :profile profile
            :accepted accepted}))
      (finally (sql! (str "DROP OWNED BY " quoted))
               (sql! (str "DROP OWNED BY " quoted-group))
               (sql! (str "DROP ROLE " quoted))
               (sql! (str "DROP ROLE " quoted-group))))))

(defn assert-rls-acquisition-race!
  [{:keys [profile accepted]} mutate mixed?]
  (let [changed?    (atom false)
        connections (atom [])
        url         (:jdbc-url profile)
        pool        (data-source
                      #(let [connection (intercepted-connection
                                          url
                                          (fn [sql]
                                            (when (and (.startsWith ^String sql
                                                                    "DECLARE ")
                                                       (compare-and-set!
                                                         changed?
                                                         false
                                                         true))
                                              (mutate))
                                            sql))]
                         (swap! connections conj connection)
                         connection))
        provider    (pg/source accepted
                               (-> profile
                                   (dissoc :jdbc-url)
                                   (assoc :data-source pool)))
        ctl         (control/create)
        invocation  (cond-> (request provider ctl)
                      mixed? (update :source-descriptors
                                     conj
                                     (spi/-source-info (pg/source
                                                         *accepted*
                                                         (-> profile
                                                             (dissoc :jdbc-url)
                                                             (assoc :data-source
                                                                    pool))))))]
    (try (let [outcome
               (try (let [session (spi/-open-session provider invocation)]
                      (try
                        (let [clauses [{:id 0
                                        :kind :pattern
                                        :terms '[[:var ?e] [:const :row/value]
                                                 [:var ?v]]}]
                              alt (first (alternatives provider
                                                       session
                                                       invocation
                                                       clauses
                                                       []))
                              cursor (open provider session invocation alt nil)]
                          (try {:rows (:rows (consume cursor ctl alt false))}
                               (finally (spi/-close-cursor! cursor))))
                        (finally (spi/-close-session! session))))
                    (catch clojure.lang.ExceptionInfo e
                      (select-keys (ex-data e) [:error])))]
           (is (= {:error :query-source/unauthorized} outcome)))
         (is @changed?)
         (is (= (if mixed? 2 1) (count @connections)))
         (is (released? ctl))
         (is (every? #(.isClosed ^Connection %) @connections))
         (is (zero? (:live-sessions (pg/statistics provider))))
         ;; The same accepted mapping must continue to fail on the next
         ;; query.
         (is (= :query-source/unauthorized
                (category #(d/q '[:find ?v :in $p :where [$p _ :row/value ?v]]
                                (pg/source accepted profile)))))
         (finally (control/close! ctl)))))

(deftest rls-bypass-grants-during-acquisition-are-unauthorized
  (rls-authorization-fixture! {}
                              (fn [{:keys [role] :as fixture}]
                                (assert-rls-acquisition-race!
                                  fixture
                                  #(sql! (str "ALTER ROLE " role " BYPASSRLS"))
                                  false))))

(deftest rls-authorization-is-rechecked-with-policy-functions-and-column-grants
  (doseq [options [{:function? true} {:columns? true} {:view? true}]]
    (rls-authorization-fixture!
      options
      (fn [{:keys [role] :as fixture}]
        (assert-rls-acquisition-race! fixture
                                      #(sql!
                                         (str "ALTER ROLE " role " BYPASSRLS"))
                                      false)
        ;; Each case gets separate relation objects inside this test's
        ;; schema.
        (sql! (str "DROP TABLE " (table "authorization_rows") " CASCADE"))
        (when (:function? options)
          (sql!
            (str "DROP FUNCTION " (table "authorization_tenant") "(text)")))))))

(deftest rls-membership-grants-during-acquisition-are-unauthorized
  (rls-authorization-fixture! {}
                              (fn [{:keys [role group] :as fixture}]
                                (assert-rls-acquisition-race!
                                  fixture
                                  #(sql! (str "GRANT " group " TO " role))
                                  false))))

(deftest mixed-sessions-check-captured-rls-authorization-with-a-fresh-connection
  (rls-authorization-fixture! {}
                              (fn [{:keys [role] :as fixture}]
                                (sql! (str "GRANT SELECT ON " (table "orders")
                                           " TO " role))
                                (assert-rls-acquisition-race!
                                  fixture
                                  #(sql! (str "ALTER ROLE " role " BYPASSRLS"))
                                  true))))

(deftest unchanged-rls-authorization-is-checked-on-the-same-connection
  (rls-authorization-fixture!
    {}
    (fn [{:keys [accepted profile]}]
      (let
        [checkouts (atom 0)
         verifications (atom 0)
         connections (atom [])
         pool
         (data-source
           #(do
              (when (> (swap! checkouts inc) 1)
                (throw (java.sql.SQLException.
                         "single-connection pool exhausted")))
              (let
                [connection
                 (intercepted-connection
                   (:jdbc-url profile)
                   (fn [sql]
                     (when
                       (.startsWith
                         ^String sql
                         (str "SELECT current_user, session_user, "
                              "row_security_active"))
                       (swap! verifications inc))
                     sql))]
                (swap! connections conj connection)
                connection)))

         provider (pg/source accepted
                             (-> profile
                                 (dissoc :jdbc-url)
                                 (assoc :data-source pool)))]
        (is (= #{["A"]}
               (set (d/q '[:find ?v :in $p :where [$p _ :row/value ?v]]
                         provider))))
        (is
          (= 2 @verifications)
          (str "authorization is checked before and after capture even without "
               "policy functions"))
        (is (= 1 @checkouts))
        (is (every? #(.isClosed ^Connection %) @connections))
        (is (zero? (:live-sessions (pg/statistics provider))))))))

(deftest nested-view-function-drift-is-detected
  (sql! (str "CREATE FUNCTION "
             (table "view_value")
             "() RETURNS text LANGUAGE sql AS $$ SELECT 'before'::text $$"))
  (sql! (str "CREATE VIEW "
             (table "inner_view")
             " AS SELECT 1::bigint AS id, "
             (table "view_value")
             "() AS v"))
  (sql! (str "CREATE VIEW " (table "outer_view")
             " AS SELECT * FROM " (table "inner_view")))
  (let [provider (pg/source (accept-relation "outer_view"
                                             {:row/value "v"}
                                             {:key-columns ["id"]})
                            *profile*)
        q        '[:find ?v :in $p :where [$p _ :row/value ?v]]]
    (is (= #{["before"]} (set (d/q q provider))))
    (sql! (str "CREATE OR REPLACE FUNCTION "
               (table "view_value")
               "() RETURNS text LANGUAGE sql AS $$ SELECT 'after'::text $$"))
    (is (= :query-source/stale-definition (category #(d/q q provider))))))

(defn function-view!
  []
  (sql! (str "CREATE FUNCTION "
             (table "capture_value")
             "() RETURNS text LANGUAGE sql AS $$ SELECT 'before'::text $$"))
  (sql! (str "CREATE VIEW "
             (table "function_capture")
             " AS SELECT 1::bigint AS id,"
             (table "capture_value")
             "() AS v"))
  (accept-relation "function_capture" {:row/value "v"} {:key-columns ["id"]}))

(defn two-connection-pool!
  []
  (let [factory     (doto (PGConnectionPoolDataSource.)
                      (.setURL (:jdbc-url *profile*)))
        available   (ArrayBlockingQueue. 2)
        borrowed    (atom 0)
        peak        (atom 0)
        checkouts   (atom 0)
        synchronize (atom nil)
        closed?     (atom false)
        first-begin (CountDownLatch. 1)
        physical    (mapv (fn [_] (.getPooledConnection factory)) (range 2))]
    (doseq [slot physical]
      (.addConnectionEventListener slot
                                   (reify
                                     ConnectionEventListener
                                     (connectionClosed [_ _]
                                       (swap! borrowed dec)
                                       (when-not @closed?
                                         (.offer available slot)))
                                     (connectionErrorOccurred [_ _])))
      (.add available slot))
    {:data-source
     (data-source
       #(let [slot (.poll available 5 TimeUnit/SECONDS)]
          (when-not slot
            (throw (java.sql.SQLTransientConnectionException.
                     "test pool checkout timed out")))
          (swap! checkouts inc)
          (swap! peak max (swap! borrowed inc))
          (let [connection (.getConnection ^javax.sql.PooledConnection slot)]
            (Proxy/newProxyInstance
              (.getClassLoader Connection)
              (into-array Class [Connection])
              (reify
                InvocationHandler
                (invoke [_ _ method args]
                  (let [^Method method method]
                    (when (and (= "prepareStatement" (.getName method))
                               (.startsWith ^String (aget ^objects args 0)
                                            "SET TRANSACTION"))
                      (.countDown first-begin)
                      (when-let [^CountDownLatch started @synchronize]
                        (.countDown started)
                        ;; Without admission both data checkouts meet here.
                        ;; With admission the first proceeds after this
                        ;; grace period and its validator can use the
                        ;; second slot.
                        (.await started 500 TimeUnit/MILLISECONDS)))
                    (try (.invoke method connection args)
                         (catch InvocationTargetException e
                           (throw (.getCause e)))))))))))

     :borrowed borrowed
     :peak peak
     :checkouts checkouts
     :synchronize synchronize
     :available available
     :first-begin first-begin
     :close #(do (reset! closed? true)
                 (run! (fn [slot] (.close ^javax.sql.PooledConnection slot))
                       physical))}))

(deftest concurrent-mixed-queries-do-not-starve-a-two-connection-pool
  (let [accepted   (function-view!)
        pool       (two-connection-pool!)
        profile    (-> *profile*
                       (dissoc :jdbc-url)
                       (assoc :data-source (:data-source pool)
                              :connect-timeout-ms 1500))
        query      '[:find ?id ?v :in $v $p :where [$v _ :row/value ?v]
                     [$p ?e :order/id ?id] :timeout 5000]
        expected   #{[1 "before"] [2 "before"] [3 "before"] [4 "before"]}
        run-query! (fn []
                     (set (d/q query
                               (pg/source accepted profile)
                               (pg/source *accepted* profile))))
        start      (CountDownLatch. 1)
        jobs       (atom [])]
    (try
      (is (= expected (run-query!))
          "one query fits the same two-connection pool")
      (reset! (:synchronize pool) (CountDownLatch. 2))
      (reset! jobs (mapv (fn [_]
                           (future (.await start)
                                   (try {:rows (run-query!)}
                                        (catch Throwable e
                                          {:error (:error (ex-data e))}))))
                         (range 2)))
      (.countDown start)
      (doseq [job @jobs]
        (let [outcome (deref job 7000 ::blocked)]
          (is (= {:rows expected} outcome))))
      (is (= 6 @(:checkouts pool)))
      (is (= 2 @(:peak pool)))
      (is (zero? @(:borrowed pool)))
      (is (= 2 (.size ^ArrayBlockingQueue (:available pool))))
      (finally (.countDown start) (run! future-cancel @jobs) ((:close pool))))))

(deftest waiting-pool-admission-times-out-without-checking-out-a-connection
  (let [accepted   (function-view!)
        pool       (two-connection-pool!)
        profile    (-> *profile*
                       (dissoc :jdbc-url)
                       (assoc :data-source (:data-source pool)
                              :connect-timeout-ms 1500))
        provider   (pg/source accepted profile)
        ordinary   (pg/source *accepted* profile)
        ctl        (control/create)
        invocation (assoc (request provider ctl)
                          :source-descriptors
                          [(spi/-source-info provider)
                           (spi/-source-info ordinary)])
        _          (reset! (:synchronize pool) (CountDownLatch. 2))
        owner      (future (let [session (spi/-open-session provider
                                                            invocation)]
                             (spi/-close-session! session)
                             :completed))]
    (try (is (.await ^CountDownLatch (:first-begin pool) 5 TimeUnit/SECONDS))
         (let [waiting (control/create {:timeout-ms 100})
               request (assoc invocation
                              :control waiting
                              :query-id (random-uuid)
                              :limits (control/limits waiting))]
           (try (is (= :query/timeout
                       (category #(spi/-open-session provider request))))
                (is (zero? (:external-requests (control/usage waiting))))
                (is (released? waiting))
                (finally (control/close! waiting))))
         (is (= :completed (deref owner 5000 ::blocked)))
         (is (= 2 @(:checkouts pool)))
         (is (zero? @(:borrowed pool)))
         (is (released? ctl))
         ;; The timed-out waiter must not retain the gate or poison the
         ;; pool.
         (is (= #{["before"]}
                (set (d/q '[:find ?v :in $p :where [$p _ :row/value ?v]]
                          provider))))
         (is (= 3 @(:checkouts pool)))
         (finally (control/close! ctl) (future-cancel owner) ((:close pool))))))

(deftest failed-verification-releases-pool-admission
  (let
    [accepted (function-view!)
     changed? (atom false)
     connections (atom [])
     url (:jdbc-url *profile*)
     pool
     (data-source
       #(let
          [connection
           (intercepted-connection
             url
             (fn [sql]
               (when (and (.startsWith ^String sql "DECLARE ")
                          (compare-and-set! changed? false true))
                 (sql!
                   (str
                     "CREATE OR REPLACE FUNCTION "
                     (table "capture_value")
                     (str "() RETURNS text LANGUAGE sql AS $$ SELECT "
                          "'after'::text $$"))))
               sql))]
          (swap! connections conj connection)
          connection))

     profile (-> *profile*
                 (dissoc :jdbc-url)
                 (assoc :data-source pool :connect-timeout-ms 500))
     q '[:find ?v :in $p :where [$p _ :row/value ?v]]]
    (is (= :query-source/stale-definition
           (category #(d/q q (pg/source accepted profile)))))
    (let [current (accept-relation "function_capture"
                                   {:row/value "v"}
                                   {:key-columns ["id"]})]
      (is (= #{["after"]} (set (d/q q (pg/source current profile))))))
    (is @changed?)
    (is (every? #(.isClosed ^Connection %) @connections))))

(deftest view-function-replacement-between-verification-and-capture-is-stale
  (let
    [accepted (function-view!)
     url (:jdbc-url *profile*)
     changed? (atom false)
     connections (atom [])
     pool
     (data-source
       #(let
          [connection
           (intercepted-connection
             url
             (fn [sql]
               (when (and (.startsWith ^String sql "DECLARE ")
                          (compare-and-set! changed? false true))
                 (sql!
                   (str
                     "CREATE OR REPLACE FUNCTION "
                     (table "capture_value")
                     (str "() RETURNS text LANGUAGE sql AS $$ SELECT "
                          "'after'::text $$"))))
               sql))]
          (swap! connections conj connection)
          connection))

     provider (pg/source accepted
                         (-> *profile*
                             (dissoc :jdbc-url)
                             (assoc :data-source pool)))
     ctl (control/create)
     invocation (request provider ctl)]
    (try (let [outcome
               (try (let [session (spi/-open-session provider invocation)]
                      (try
                        (let [clauses [{:id 0
                                        :kind :pattern
                                        :terms '[[:var ?e] [:const :row/value]
                                                 [:var ?v]]}]
                              alt (first (alternatives provider
                                                       session
                                                       invocation
                                                       clauses
                                                       []))
                              cursor (open provider session invocation alt nil)]
                          (try {:rows (:rows (consume cursor ctl alt false))}
                               (finally (spi/-close-cursor! cursor))))
                        (finally (spi/-close-session! session))))
                    (catch clojure.lang.ExceptionInfo e
                      (select-keys (ex-data e) [:error])))]
           (is (= {:error :query-source/stale-definition} outcome)))
         (is @changed?)
         (is (released? ctl))
         (is (every? #(.isClosed ^Connection %) @connections))
         (is (zero? (:live-sessions (pg/statistics provider))))
         (finally (control/close! ctl)))))

(deftest restoring-a-view-function-does-not-hide-a-capture-time-change
  (let
    [accepted (function-view!)
     url (:jdbc-url *profile*)
     changed? (atom false)
     restored? (atom false)
     pool
     (data-source
       #(intercepted-connection
          url
          (fn [sql]
            (when (and (.startsWith ^String sql "DECLARE ")
                       (compare-and-set! changed? false true))
              (sql!
                (str
                  "CREATE OR REPLACE FUNCTION "
                  (table "capture_value")
                  (str "() RETURNS text LANGUAGE sql AS $$ SELECT "
                       "'after'::text $$"))))
            (when (and (.startsWith ^String sql "CLOSE ")
                       @changed?
                       (compare-and-set! restored? false true))
              (sql!
                (str
                  "CREATE OR REPLACE FUNCTION "
                  (table "capture_value")
                  (str "() RETURNS text LANGUAGE sql AS $$ SELECT "
                       "'before'::text $$"))))
            sql)))

     provider (pg/source accepted
                         (-> *profile*
                             (dissoc :jdbc-url)
                             (assoc :data-source pool)))]
    (is (= :query-source/stale-definition
           (category #(d/q '[:find ?v :in $p :where [$p _ :row/value ?v]]
                           provider))))
    (is @changed?)
    (is @restored?)
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest captured-function-verification-reuses-one-pooled-connection-and-replays
  (let [accepted  (function-view!)
        checkouts (atom 0)
        returns   (atom 0)
        pool      (doto (PGConnectionPoolDataSource.)
                    (.setURL (:jdbc-url *profile*)))
        pooled    (.getPooledConnection pool)
        listener  (reify
                    ConnectionEventListener
                    (connectionClosed [_ _] (swap! returns inc))
                    (connectionErrorOccurred [_ _]))
        _         (.addConnectionEventListener pooled listener)
        profile   (-> *profile*
                      (dissoc :jdbc-url)
                      (assoc :data-source
                             (data-source #(do (swap! checkouts inc)
                                               (.getConnection pooled)))))
        provider  (pg/source accepted profile)]
    (try (replay-captured
           provider
           #(sql!
              (str
                "CREATE OR REPLACE FUNCTION "
                (table "capture_value")
                "() RETURNS text LANGUAGE sql AS $$ SELECT 'after'::text $$")))
         (is (= 1 @checkouts))
         (is (= 1 @returns))
         (is (zero? (:live-sessions (pg/statistics provider))))
         (finally (.close pooled)))))

(deftest mixed-function-verification-preserves-the-ordinary-data-snapshot
  (function-view!)
  (doseq [replace? [false true]]
    (sql! (str "UPDATE " (table "orders") " SET title='Alpha' WHERE id=1"))
    (sql! (str "CREATE OR REPLACE FUNCTION "
               (table "capture_value")
               "() RETURNS text LANGUAGE sql AS $$ SELECT 'before'::text $$"))
    (let
      [accepted (accept-relation "function_capture"
                                 {:row/value "v"}
                                 {:key-columns ["id"]})
       url (:jdbc-url *profile*)
       db *db*
       changed? (atom false)
       checkouts (atom 0)
       connections (atom [])
       update-sql
       (str "UPDATE " (table "orders") " SET title='changed' WHERE id=1")

       pool
       (data-source
         #(do
            (when (= 2 (swap! checkouts inc))
              (with-open [stmt (.createStatement ^Connection db)]
                (.execute stmt update-sql)))
            (let
              [connection
               (intercepted-connection
                 url
                 (fn [sql]
                   (when (and replace?
                              (.startsWith ^String sql "DECLARE ")
                              (compare-and-set! changed? false true))
                     (sql!
                       (str
                         "CREATE OR REPLACE FUNCTION "
                         (table "capture_value")
                         (str "() RETURNS text LANGUAGE sql AS $$ SELECT "
                              "'after'::text $$"))))
                   sql))]
              (swap! connections conj connection)
              connection)))

       profile (-> *profile*
                   (dissoc :jdbc-url)
                   (assoc :data-source pool))
       view (pg/source accepted profile)
       ordinary (pg/source *accepted* profile)
       query '[:find ?id ?title ?v :in $v $p
               :where [$v _ :row/value ?v] [$p ?e :order/id ?id]
               [$p ?e :order/title ?title]]]
      (if replace?
        (do (is (= :query-source/stale-definition
                   (category #(d/q query view ordinary))))
            (is @changed?))
        (is (= #{[1 "Alpha" "before"] [2 "βeta" "before"]
                 [3 "x'; DROP TABLE orders; --" "before"]}
               (set (d/q query view ordinary)))))
      (is (= 2 @checkouts))
      (is (every? #(.isClosed ^Connection %) @connections))
      (is (zero? (:live-sessions (pg/statistics view))))
      (is (zero? (:live-sessions (pg/statistics ordinary)))))))

(deftest cancellation-closes-the-mixed-function-validation-connection
  (let [accepted    (function-view!)
        url         (:jdbc-url *profile*)
        checkouts   (atom 0)
        connections (atom [])
        entered     (CountDownLatch. 1)
        pool        (data-source #(let [validation? (= 2 (swap! checkouts inc))
                                        connection
                                        (intercepted-connection
                                          url
                                          (fn [sql]
                                            (if (and validation?
                                                     (.contains ^String sql
                                                                "p.xmin::text"))
                                              (do (.countDown entered)
                                                  "SELECT pg_sleep(30)")
                                              sql)))]
                                    (swap! connections conj connection)
                                    connection))
        profile     (-> *profile*
                        (dissoc :jdbc-url)
                        (assoc :data-source pool))
        provider    (pg/source accepted profile)
        ordinary    (pg/source *accepted* profile)
        ctl         (control/create)
        invocation  (assoc (request provider ctl)
                           :source-descriptors
                           [(spi/-source-info provider)
                            (spi/-source-info ordinary)])
        result      (future (try (let [session (spi/-open-session provider
                                                                  invocation)]
                                   (spi/-close-session! session)
                                   :unexpected-success)
                                 (catch clojure.lang.ExceptionInfo e
                                   (:error (ex-data e)))))]
    (try (is (.await entered 5 TimeUnit/SECONDS))
         (control/cancel! ctl
                          {:error :query-source/cancelled :phase :execution})
         (is (= :query-source/cancelled (deref result 5000 :blocked)))
         (is (= 2 @checkouts))
         (is (every? #(.isClosed ^Connection %) @connections))
         (is (released? ctl))
         (is (zero? (:live-sessions (pg/statistics provider))))
         (finally (control/close! ctl) (future-cancel result)))))

(deftest mixed-function-validation-obeys-the-retained-memory-budget
  (let [accepted    (function-view!)
        url         (:jdbc-url *profile*)
        checkouts   (atom 0)
        connections (atom [])
        pool        (data-source #(let [connection (DriverManager/getConnection
                                                     url)]
                                    (swap! checkouts inc)
                                    (swap! connections conj connection)
                                    connection))
        profile     (-> *profile*
                        (dissoc :jdbc-url)
                        (assoc :data-source pool))
        provider    (pg/source accepted profile)
        ordinary    (pg/source *accepted* profile)
        ;; The first connection fits (from 1.75 MiB); the validation
        ;; connection does not (until 2.75 MiB).
        ctl         (control/create {:limits {:retained-bytes
                                              (* 2 1024 1024)}})
        invocation  (assoc (request provider ctl)
                           :source-descriptors
                           [(spi/-source-info provider)
                            (spi/-source-info ordinary)])]
    (try (is (= :query-source/limit
                ;; A session that opens anyway is closed, so its transaction
                ;; cannot block the fixture's DROP SCHEMA.
                (category #(spi/-close-session!
                             (spi/-open-session provider invocation)))))
         (is (= 1 @checkouts))
         (is (every? #(.isClosed ^Connection %) @connections))
         (is (released? ctl))
         (is (zero? (:live-sessions (pg/statistics provider))))
         (finally (control/close! ctl)))))

(deftest captured-lookups-preserve-binding-ids-without-further-sql
  (sql! (str "CREATE VIEW " (table "lookup_view")
             " AS SELECT id,title AS v FROM " (table "orders")))
  (let [provider (pg/source (accept-relation "lookup_view"
                                             {:row/value "v"}
                                             {:key-columns ["id"]})
                            *profile*)
        ctl      (control/create)
        request  (request provider ctl)
        session  (spi/-open-session provider request)
        clauses  [{:id 0
                   :kind :pattern
                   :terms '[[:var ?e] [:const :row/value] [:var ?v]]}]]
    (try (let [alt      (first (filter #(= :value-lookup
                                           (get-in % [:access :kind]))
                                       (alternatives provider
                                                     session
                                                     request
                                                     clauses
                                                     [{:variable '?v
                                                       :type :string
                                                       :nullable? false}])))
               requests (:external-requests (control/usage ctl))
               cursor   (open provider
                              session
                              request
                              alt
                              [{:binding-id 11 :values ["Alpha"]}
                               {:binding-id 12 :values ["missing"]}
                               {:binding-id 13 :values ["βeta"]}])]
           (try (let [result (consume cursor ctl alt true)]
                  (is (= [11 13] (:ids result)))
                  (is (= ["Alpha" "βeta"] (mapv second (:rows result))))
                  (is (= requests (:external-requests (control/usage ctl)))))
                (finally (spi/-close-cursor! cursor))))
         (finally (spi/-close-session! session)))
    (is (every? #(nil? @(:snapshot %)) (vals (:views session))))
    (is (released? ctl))
    (control/close! ctl)))

(deftest captured-key-and-value-lookups-build-once-and-reuse-session-indexes
  (sql! (str "CREATE TABLE "
             (table "indexed_parent")
             " (id bigint PRIMARY KEY, v bigint) PARTITION BY RANGE(id)"))
  (sql! (str "CREATE TABLE "
             (table "indexed_child")
             " PARTITION OF "
             (table "indexed_parent")
             " FOR VALUES FROM (0) TO (2000)"))
  (sql! (str "INSERT INTO "
             (table "indexed_parent")
             " SELECT i,i*10 FROM generate_series(1,1200) i"))
  (sql! (str "CREATE VIEW " (table "indexed_view")
             " AS SELECT * FROM " (table "indexed_parent")))
  (sql! (str "CREATE MATERIALIZED VIEW " (table "indexed_materialized")
             " AS SELECT * FROM " (table "indexed_parent")))
  (sql! (str "CREATE TABLE "
             (table "indexed_rls")
             " (id bigint PRIMARY KEY, v bigint)"))
  (sql! (str "INSERT INTO " (table "indexed_rls")
             " SELECT * FROM " (table "indexed_parent")))
  (sql! (str "ALTER TABLE " (table "indexed_rls") " ENABLE ROW LEVEL SECURITY"))
  (sql! (str "CREATE POLICY visible ON " (table "indexed_rls") " USING (true)"))
  (let [role   (str "federation_index_" (.replace (str (random-uuid)) "-" ""))
        quoted (jdbc/identifier role)]
    (sql! (str "CREATE ROLE " quoted " NOLOGIN"))
    (try
      (sql! (str "GRANT USAGE ON SCHEMA " (jdbc/identifier *schema*)
                 " TO " quoted))
      (sql! (str "GRANT SELECT ON " (table "indexed_rls") " TO " quoted))
      (doseq [name ["indexed_parent" "indexed_view" "indexed_materialized"
                    "indexed_rls"]]
        (let [profile     (cond-> (dissoc *profile* :fetch-size)
                            (= name "indexed_rls") (assoc :role role))
              accepted    (accept-relation name
                                           {:row/value "v"}
                                           (when (#{"indexed_view"
                                                    "indexed_materialized"}
                                                  name)
                                             {:key-columns ["id"]})
                                           profile)
              provider    (pg/source accepted profile)
              ctl         (control/create)
              request     (request provider ctl)
              session     (spi/-open-session provider request)
              descriptor  (spi/-source-info provider)
              entity-type (get-in accepted [:identity :type])
              keys        (mapv #(* 17 %) (range 1 65))]
          (try
            (doseq [[kind variable attribute type key-value]
                    [[:entity-lookup '?e :row/value entity-type
                      #(ref/entity-ref entity-type [%])]
                     [:value-lookup '?v :row/id :long identity]
                     [:value-lookup '?v :row/value :long #(* 10 %)]]]
              (let [clauses [{:id 0
                              :kind :pattern
                              :terms [[:var '?e] [:const attribute]
                                      [:var '?v]]}]
                    alt     (first (filter #(= kind (get-in % [:access :kind]))
                                           (alternatives provider
                                                         session
                                                         request
                                                         clauses
                                                         [{:variable variable
                                                           :type type
                                                           :nullable? false}])))
                    keys    (if (= kind :entity-lookup) (subvec keys 0 8) keys)
                    inputs  (mapv (fn [i k]
                                    {:binding-id (+ 100 i)
                                     :values [(key-value k)]})
                                  (range)
                                  (conj keys 999999))
                    before  (:external-requests (control/usage ctl))]
                (is (some? alt))
                (doseq [replay (range 2)]
                  (let [cursor (open provider session request alt inputs)]
                    (try
                      (let [result (consume cursor ctl alt true)
                            actual (mapv
                                     (fn [id row]
                                       (let [values (zipmap (map :variable
                                                                 (:columns alt))
                                                            row)]
                                         [id
                                          (first (ref/key-tuple (values '?e)))
                                          (values '?v)]))
                                     (:ids result)
                                     (:rows result))]
                        (is (= (mapv (fn [i k] [(+ 100 i) k
                                                (if (= attribute :row/id)
                                                  k
                                                  (* k 10))])
                                     (range)
                                     keys)
                               actual))
                        ;; First open scans once to build. Later opens
                        ;; inspect only bucket matches, including the
                        ;; missing-key case.
                        (is (= (+ (if (zero? replay) 1200 0) (count keys))
                               (:read-rows (spi/-cursor-metrics cursor)))
                            (str name " " kind " " attribute))
                        (is (= before
                               (:external-requests (control/usage ctl)))))
                      (finally (spi/-close-cursor! cursor)))))))
            (is (= 3
                   (count @(get-in session
                                   [:views (:definition-fingerprint descriptor)
                                    :indexes]))))
            (finally (spi/-close-session! session)))
          (is (every? #(and (nil? @(:snapshot %))
                            (nil? @(:indexes %)))
                      (vals (:views session))))
          (is (released? ctl))
          (control/close! ctl)))
      (finally (sql! (str "DROP OWNED BY " quoted))
               (sql! (str "DROP ROLE " quoted))))))

(deftest captured-lookups-remain-correct-when-index-admission-is-denied
  (sql! (str "CREATE VIEW " (table "tight_lookup")
             " AS SELECT id,title AS v FROM " (table "orders")))
  (let [provider (pg/source (accept-relation "tight_lookup"
                                             {:row/value "v"}
                                             {:key-columns ["id"]})
                            *profile*)
        ctl      (control/create)
        request  (request provider ctl)
        session  (spi/-open-session provider request)
        clauses  [{:id 0
                   :kind :pattern
                   :terms '[[:var ?e] [:const :row/value] [:var ?v]]}]]
    (try (let [alt      (first (filter #(= :value-lookup
                                           (get-in % [:access :kind]))
                                       (alternatives provider
                                                     session
                                                     request
                                                     clauses
                                                     [{:variable '?v
                                                       :type :string
                                                       :nullable? false}])))
               before   (:retained-bytes (control/usage ctl))
               ;; The cursor and one owned page fit; optional index
               ;; admission cannot also leave its promised output headroom.
               pressure (control/reserve! ctl
                                          {:retained-bytes (- (:retained-bytes
                                                                (control/limits
                                                                  ctl))
                                                              before
                                                              786432)})]
           (try (dotimes [_ 2]
                  (let [cursor (open provider
                                     session
                                     request
                                     alt
                                     [{:binding-id 11 :values ["Alpha"]}
                                      {:binding-id 12 :values ["missing"]}])]
                    (try (is (= [11] (:ids (consume cursor ctl alt true))))
                         (is (= 8 (:read-rows (spi/-cursor-metrics cursor))))
                         (finally (spi/-close-cursor! cursor)))))
                (finally (control/release! pressure)))
           (is (= before (:retained-bytes (control/usage ctl)))))
         (finally (spi/-close-session! session)))
    (is (released? ctl))
    (control/close! ctl)))

(deftest captured-indexes-preserve-typed-keys-and-native-witnesses
  (sql!
    (str
      "CREATE VIEW "
      (table "typed_lookup")
      " AS SELECT * FROM (VALUES "
      (str "(DATE "
           "'2024-02-29',1::bigint,false,decode('ab','hex'),1.0::numeric,'NaN':"
           ":float8,DATE '2024-02-29',2::bigint),")
      (str "(DATE "
           "'2024-02-29',2,true,decode('ab','hex'),1.00::numeric,'-0'::float8,D"
           "ATE '2024-02-29',1),")
      "(DATE '2025-02-28',3,false,NULL,NULL,'0'::float8,NULL,1)"
      ") AS t(day,id,flag,bytes,amount,f,parent_day,parent_id)"))
  (let [options     {:key-columns ["day" "id"]}
        provisional (accept-relation "typed_lookup" {} options)
        entity-type (get-in provisional [:identity :type])
        day         (java.time.LocalDate/parse "2024-02-29")
        later       (java.time.LocalDate/parse "2025-02-28")
        entity      #(ref/entity-ref entity-type [day %])
        accepted    (accept-relation "typed_lookup"
                                     {:row/flag "flag"
                                      :row/bytes "bytes"
                                      :row/amount "amount"
                                      :row/float "f"
                                      :row/reference
                                      {:columns ["parent_day" "parent_id"]
                                       :reference
                                       {:domain (get-in entity-type
                                                        [:parameters
                                                         :identity-domain-id])
                                        :type entity-type}}}
                                     options)
        compiled    (mapping/compile-logical-mapping accepted)
        facts       (vec (mapcat (fn [[key attrs]]
                                   (mapping/project-facts compiled key attrs))
                           [[[day 1]
                             {:row/flag false
                              :row/bytes (byte-array [(unchecked-byte 171)])
                              :row/amount 1.0M
                              :row/float Double/NaN
                              :row/reference (entity 2)}]
                            [[day 2]
                             {:row/flag true
                              :row/bytes (byte-array [(unchecked-byte 171)])
                              :row/amount 1.00M
                              :row/float -0.0
                              :row/reference (entity 1)}]
                            [[later 3] {:row/flag false :row/float 0.0}]]))]
    (doseq [fusion? [true false]
            :let    [provider (pg/source accepted
                                         (assoc *profile* :fusion? fusion?))]]
      (doseq [[attribute values]
              [[:row/flag [false true]]
               [:row/bytes
                [(byte-array [(unchecked-byte 171)]) (byte-array [0])]]
               [:row/amount [1.0M 1.00M 1.000M]]
               [:row/float [Double/NaN -0.0 0.0]]
               [:row/reference [(entity 1) (entity 2) (entity 99)]]
               [:row/id [[day 1] [day 2] [later 3] [day 99]]]]]
        (let [query     {:find '[?key ?witness]
                         :in '[$p [[?v ?witness]]]
                         :where [['$p '?e attribute '?v] '[$p ?e :row/id ?key]]}
              witnesses (into []
                              (mapcat #(vector [% :first] [% :again]))
                              values)]
          (is (= (set (d/q query facts witnesses))
                 (set (d/q query provider witnesses)))
              (str attribute " " fusion?))))
      (is (= #{[[day 1]] [[day 2]]}
             (set (d/q '[:find ?key :in $p :where [$p ?e :row/amount 1.000M]
                         [$p ?e :row/id ?key]]
                       provider))))
      (doseq [[attribute x] [[:row/flag false]
                             [:row/bytes (byte-array [(unchecked-byte 171)])]
                             [:row/float -0.0]]]
        (let [query {:find '[?key]
                     :in '[$p]
                     :where [['$p '?e attribute x] '[$p ?e :row/id ?key]]}]
          (is (= (set (d/q query facts)) (set (d/q query provider))))))
      (is (zero? (:live-sessions (pg/statistics provider)))))
    (let [provider (pg/source accepted *profile*)
          ctl      (control/create)
          request  (request provider ctl)
          session  (spi/-open-session provider request)
          clauses  [{:id 0
                     :kind :pattern
                     :terms '[[:var ?e] [:const :row/bytes] [:var ?v]]}]
          alt      (first (filter #(= :value-lookup (get-in % [:access :kind]))
                                  (alternatives provider
                                                session
                                                request
                                                clauses
                                                [{:variable '?v
                                                  :type :bytes
                                                  :nullable? false}])))]
      (try
        (let [input  (byte-array [(unchecked-byte 171)])
              cursor (open provider
                           session
                           request
                           alt
                           [{:binding-id 17 :values [input]}])]
          ;; Both caller inputs and returned batches may be mutable;
          ;; neither may change the session's cached byte keys or captured
          ;; rows.
          (aset-byte input 0 (byte 0))
          (try (let [result (consume cursor ctl alt true)]
                 (is (= [17 17] (:ids result)))
                 (aset-byte ^bytes (second (first (:rows result))) 0 (byte 0)))
               (finally (spi/-close-cursor! cursor))))
        (let [cursor (open provider
                           session
                           request
                           alt
                           [{:binding-id 18
                             :values [(byte-array [(unchecked-byte 171)])]}])]
          (try (let [result (consume cursor ctl alt true)]
                 (is (= [18 18] (:ids result)))
                 (is (every? #(= [(unchecked-byte 171)] (vec (second %)))
                             (:rows result)))
                 (is (= 2 (:read-rows (spi/-cursor-metrics cursor)))))
               (finally (spi/-close-cursor! cursor))))
        (finally (spi/-close-session! session)))
      (is (released? ctl))
      (control/close! ctl))))

(defn large-fields!
  []
  (sql!
    (str
      "CREATE TABLE "
      (table "large_fields")
      (str " (id bigint PRIMARY KEY, title text, payload text, bytes bytea, "
           "parent bigint)")))
  (sql!
    (str "INSERT INTO " (table "large_fields")
         " VALUES "
         "(1,'one',repeat('x',1000000),decode(repeat('ab',1000000),'hex'),2),"
         "(2,'two','small',decode('ab','hex'),NULL),(3,'three',NULL,NULL,NULL),"
         "(4,'four','',decode('','hex'),NULL)")))

(deftest existence-only-large-fields-work-through-scans-fusion-and-lookups
  (large-fields!)
  (let [attrs       {:row/title "title"
                     :row/payload "payload"
                     :row/bytes "bytes"
                     :row/reference {:columns ["id" "payload"]
                                     :reference {:domain [:large-reference 0]
                                                 :type (mapping/entity-type
                                                         ref/type-contract
                                                         [:large-reference 0]
                                                         [:long :string])}}}
        accepted    (accept-relation "large_fields" attrs)
        q           '[:find ?id :in $p :where [$p ?e :row/id ?id]
                      [$p ?e :row/payload _] [$p ?e :row/bytes _]]
        title-query '[:find ?title :in $p :where [$p ?e :row/title ?title]
                      [$p ?e :row/payload _]]]
    (doseq [fusion?     [false true]
            relational? [false true]
            :let        [provider (pg/source accepted
                                             (assoc *profile*
                                                    :fusion? fusion?
                                                    :relational? relational?))]]
      (is (= #{[1] [2] [4]} (set (d/q q provider))))
      (is (= #{["one"] ["two"] ["four"]} (set (d/q title-query provider))))
      (is (= #{[1] [2] [4]}
             (set (d/q '[:find ?id :in $p :where [$p ?e :row/id ?id]
                         [$p ?e :row/reference _]]
                       provider))))
      (is (= #{[1]}
             (set (d/q '[:find ?id :in $p [?id ...] :where
                         [$p ?e :row/id ?id] [$p ?e :row/payload _]
                         [$p ?e :row/bytes _]]
                       provider
                       [1 3]))))
      (doseq [attribute [:row/payload :row/bytes]]
        (is (= :query-source/limit
               (category
                 #(d/q {:find '[?v] :in '[$p] :where [['$p '_ attribute '?v]]}
                       provider)))))
      (is (zero? (:live-sessions (pg/statistics provider)))))
    (let [provider    (pg/source accepted *profile*)
          q           '[:find (count ?e) . :in $p :where [$p ?e :row/payload _]
                        [$p ?e :row/bytes _]]
          unprojected '[:find ?id :in $p :where [$p ?e :row/id ?id]
                        [$p ?e :row/payload ?unused]
                        [$p ?other :row/title "two"]]]
      (is (= 3 (d/q q provider)))
      (is (relational-plan? (d/explain {:run? true} q provider)))
      (is (= #{[1] [2] [4]} (set (d/q unprojected provider))))
      (is (relational-plan? (d/explain {:run? true} unprojected provider))))
    (let [provider (pg/source accepted (assoc *profile* :relational? false))
          ctl      (control/create)
          request  (request provider ctl)
          session  (spi/-open-session provider request)
          clauses  [{:id 0
                     :kind :pattern
                     :terms '[[:var ?e] [:const :row/id] [:var ?id]]}
                    {:id 1
                     :kind :pattern
                     :terms '[[:var ?e] [:const :row/payload] [:ignore]]}]
          type     (get-in accepted [:identity :type])]
      (try (let [alt    (first (alternatives
                                 provider
                                 session
                                 request
                                 clauses
                                 [{:variable '?e :type type :nullable? false}]))
                 cursor (open provider
                              session
                              request
                              alt
                              [{:binding-id 41
                                :values [(ref/entity-ref type [1])]}
                               {:binding-id 43
                                :values [(ref/entity-ref type [3])]}])]
             (try (let [result (consume cursor ctl alt true)]
                    (is (= [41] (:ids result)))
                    (is (= [1] (mapv second (:rows result)))))
                  (finally (spi/-close-cursor! cursor))))
           (finally (spi/-close-session! session)))
      (is (released? ctl))
      (control/close! ctl))))

(deftest presence-checks-still-validate-unrepresentable-values
  (sql! (str "UPDATE "
             (table "orders")
             " SET amount='NaN'::numeric, stamp='infinity' WHERE id=1"))
  (doseq [relational? [false true]
          attribute   [:order/amount :order/stamp]
          :let        [provider (source {:relational? relational?})
                       q        {:find '[?id]
                                 :in '[$p]
                                 :where ['[$p ?e :order/id ?id]
                                         ['$p '?e attribute '_]]}]]
    (is (= :query-source/invalid (category #(d/q q provider))))))

(deftest captured-existence-checks-preserve-large-field-presence-and-replay
  (large-fields!)
  (sql! (str "CREATE VIEW " (table "large_view")
             " AS SELECT * FROM " (table "large_fields")))
  (let [accepted (accept-relation "large_view"
                                  {:row/value "title"
                                   :row/payload "payload"
                                   :row/bytes "bytes"}
                                  {:key-columns ["id"]})
        provider (pg/source accepted *profile*)
        q        '[:find ?id :in $p :where [$p ?e :row/id ?id]
                   [$p ?e :row/payload _] [$p ?e :row/bytes _]]]
    (is (= #{[1] [2] [4]} (set (d/q q provider))))
    (is (= #{["one"] ["two"] ["three"] ["four"]}
           (set (d/q '[:find ?v :in $p :where [$p _ :row/value ?v]] provider))))
    (doseq [attribute [:row/payload :row/bytes]]
      (is (= :query-source/limit
             (category
               #(d/q {:find '[?v] :in '[$p] :where [['$p '_ attribute '?v]]}
                     provider)))))
    (doseq [[attribute key] [[:row/payload "missing"]
                             [:row/bytes (byte-array [0])]]]
      (is (= :query-source/limit
             (category
               #(d/q {:find '[?e] :in '[$p ?v] :where [['$p '?e attribute '?v]]}
                     provider
                     key))))
      (is (= :query-source/limit
             (category
               #(d/q {:find '[?e] :in '[$p] :where [['$p '?e attribute key]]}
                     provider)))))
    (let [ctl     (control/create)
          request (request provider ctl)
          session (spi/-open-session provider request)
          clauses [{:id 0
                    :kind :pattern
                    :terms '[[:var ?e] [:const :row/id] [:var ?id]]}
                   {:id 1
                    :kind :pattern
                    :terms '[[:var ?e] [:const :row/payload] [:ignore]]}
                   {:id 2
                    :kind :pattern
                    :terms '[[:var ?e] [:const :row/bytes] [:ignore]]}]]
      (try (let [alt      (first
                            (alternatives provider session request clauses []))
                 read!    (fn []
                            (let [cursor
                                  (open provider session request alt nil)]
                              (try (set (map second
                                             (:rows
                                               (consume cursor ctl alt false))))
                                   (finally (spi/-close-cursor! cursor)))))
                 requests (:external-requests (control/usage ctl))]
             (is (= #{1 2 4} (read!)))
             (sql!
               (str "UPDATE "
                    (table "large_fields")
                    " SET title='changed', payload=NULL,bytes=NULL WHERE id=1"))
             (is (= #{1 2 4} (read!)))
             (is (= requests (:external-requests (control/usage ctl)))))
           (finally (spi/-close-session! session)))
      (is (released? ctl))
      (control/close! ctl))
    (is (= #{[2] [4]} (set (d/q q provider))))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest captured-materialized-values-enforce-combined-row-cap
  (sql! (str
          "CREATE VIEW "
          (table "combined_view")
          " AS SELECT 1::bigint AS id,repeat('a',80) AS a,repeat('b',80) AS b"))
  (let [accepted (accept-relation "combined_view"
                                  {:row/a "a" :row/b "b"}
                                  {:key-columns ["id"]})
        provider (pg/source accepted (assoc *profile* :max-row-bytes 128))]
    (is (= #{[1]}
           (set (d/q '[:find ?id :in $p :where [$p ?e :row/id ?id]
                       [$p ?e :row/a _] [$p ?e :row/b _]]
                     provider))))
    (is (= #{[(apply str (repeat 80 "a"))]}
           (set (d/q '[:find ?a :in $p :where [$p ?e :row/a ?a]
                       [$p ?e :row/b _]]
                     provider))))
    (is (= :query-source/limit
           (category #(d/q '[:find ?a ?b :in $p :where [$p ?e :row/a ?a]
                             [$p ?e :row/b ?b]]
                           provider))))))

(deftest decimal-repeated-variables-agree-between-fusion-and-separate-accesses
  (sql! (str "CREATE TABLE "
             (table "fusion_decimals")
             " (id bigint PRIMARY KEY, a numeric, b numeric)"))
  (sql! (str "INSERT INTO "
             (table "fusion_decimals")
             " VALUES (1,1.0,1.00),(2,2.0,2.0)"))
  (sql! (str "CREATE VIEW " (table "fusion_decimal_view")
             " AS SELECT * FROM " (table "fusion_decimals")))
  (doseq [[name options] [["fusion_decimals" {}]
                          ["fusion_decimal_view" {:key-columns ["id"]}]]
          :let           [accepted (accept-relation name
                                                    {:row/a "a" :row/b "b"}
                                                    options)
                          compiled (mapping/compile-logical-mapping accepted)
                          facts    (vec (mapcat (fn [[id a b]]
                                                  (mapping/project-facts
                                                    compiled
                                                    [id]
                                                    {:row/a a :row/b b}))
                                          [[1 1.0M 1.00M] [2 2.0M 2.0M]]))
                          entities (mapv #(ref/entity-ref
                                            (get-in accepted [:identity :type])
                                            [%])
                                         [1 2])]
          attributes     [[:row/a :row/b] [:row/b :row/a]]
          :let           [[a b] attributes
                          q     {:find '[?id ?v]
                                 :in '[$p]
                                 :where ['[$p ?e :row/id ?id] ['$p '?e a '?v]
                                         ['$p '?e b '?v]]}]]
    (is (= #{[2 2.0M]} (set (d/q q facts))))
    (doseq [fusion? [false true]
            :let    [provider  (pg/source accepted
                                          (assoc *profile*
                                                 :fusion? fusion?
                                                 :relational? false))
                     explained (d/explain {:run? true} q provider)]]
      (is (= #{[2 2.0M]} (set (d/q q provider)))
          (pr-str [name attributes fusion?]))
      (is (= 1 (:result-rows explained)))
      (is (= (if fusion? [3] [1 1 1])
             (sort (map #(count (:covers %))
                        (mapcat :steps (:regions explained))))))
      (is (not (relational-plan? explained)))
      (is (= #{[2 2.0M]}
             (set (d/q (assoc q :in '[$p [?e ...]]) provider entities))))
      (doseq [[v expected] [[1.0M #{}] [2.0M #{[2 2.0M]}] [2.00M #{}]]]
        (is (= expected (set (d/q (assoc q :in '[$p ?v]) provider v)))))
      ;; Constants and explicit predicates keep Clojure numeric
      ;; equivalence.
      (is (= #{[1]}
             (set (d/q '[:find ?id :in $p :where [$p ?e :row/id ?id]
                         [$p ?e :row/a 1.0M] [$p ?e :row/b 1.0M]]
                       provider))))
      (is (= #{[1] [2]}
             (set (d/q '[:find ?id :in $p :where [$p ?e :row/id ?id]
                         [$p ?e :row/a ?a] [$p ?e :row/b ?b] [(= ?a ?b)]]
                       provider))))
      (is (zero? (:live-sessions (pg/statistics provider)))))))

(defn fragment-plan?
  [explanation]
  (some #(= :relational-fragment-v1 (:policy %)) (:regions explanation)))

(deftest bounded-postgres-identity-range-can-drive-indexed-native-lookups
  (sql! (str "CREATE TABLE "
             (table "window_events")
             " (id bigint PRIMARY KEY, name text, stamp timestamp)"))
  (sql!
    (str
      "INSERT INTO "
      (table "window_events")
      (str " SELECT i, 'key-' || i, timestamp '2024-01-01' + i * interval '1 "
           "day' FROM generate_series(1,64) i")))
  (let [provider (pg/source (accept-relation "window_events"
                                             {:row/name "name"
                                              :row/stamp "stamp"})
                            *profile*)
        base     '{:find [?id ?name]
                   :in [$ $events ?lo ?hi]
                   :where [[$events ?e :row/id ?id] [(<= ?lo ?id)] [(< ?id ?hi)]
                           [$events ?e :row/name ?key] [?n :host/key ?key]
                           [?n :host/source :active] [?n :host/name ?name]]}
        bounded  (-> base
                     (update :in into '[?start ?end])
                     (update :where
                             into
                             '[[$events ?e :row/stamp ?ts] [(>= ?ts ?start)]
                               [(< ?ts ?end)]]))
        start    (LocalDateTime/parse "2024-01-03T00:00")
        end      (LocalDateTime/parse "2024-01-05T00:00")
        conn     (d/create-conn nil
                                {:host/key {:db/valueType :db.type/string}
                                 :host/source {:db/valueType :db.type/keyword}
                                 :host/name {:db/valueType :db.type/string}}
                                {:kv-opts {:inmemory? true}
                                 :background-sampling? false})]
    (try
      (d/transact!
        conn
        [{:host/key "key-2" :host/source :active :host/name "name-2"}])
      (is (fragment-plan?
            (d/explain {:run? false} bounded @conn provider 1 5 start end)))
      (is (= #{[2 "name-2"]} (set (d/q bounded @conn provider 1 5 start end))))
      (d/transact! conn
                   (mapv #(hash-map :host/key (str "key-" %)
                                    :host/source :active
                                    :host/name (str "name-" %))
                         (cons 1 (range 3 65))))
      (doseq [[q args expected]
              [[base [] #{[1 "name-1"] [2 "name-2"] [3 "name-3"] [4 "name-4"]}]
               [bounded [start end] #{[2 "name-2"] [3 "name-3"]}]]]
        (let [plan (apply d/explain {:run? true} q @conn provider 1 5 args)]
          (is (not (fragment-plan? plan)))
          (is (= :access (get-in plan [:regions 0 :operators 0 :kind])))
          (is (= (count expected) (read-rows plan)))
          (is (= expected (set (apply d/q q @conn provider 1 5 args))))))
      (finally (d/close conn)))))

(defn fragment-fixture!
  [customers orders-per-customer f]
  (sql! (str "CREATE TABLE "
             (table "fragment_orders")
             " (id bigint PRIMARY KEY, customer bigint)"))
  (sql! (str "CREATE TABLE "
             (table "fragment_items")
             " (id bigint PRIMARY KEY, order_id bigint, price numeric(18,4))"))
  (sql! (str "INSERT INTO "
             (table "fragment_orders")
             " SELECT i, 1+(i-1)/"
             orders-per-customer
             " FROM generate_series(1,"
             (* customers orders-per-customer)
             ") i"))
  (sql! (str "INSERT INTO " (table "fragment_items")
             " SELECT id,id,1.2500 FROM " (table "fragment_orders")))
  (let [declaration {:source-instance-id unit/source-id
                     :identity-attribute :row/id}
        orders      (pg/accept-mapping
                      (pg/discover *profile* [*schema* "fragment_orders"])
                      (assoc declaration
                             :relation-id :test/fragment-orders
                             :attributes {:order/customer "customer"}))
        items       (pg/accept-mapping
                      (pg/discover *profile* [*schema* "fragment_items"])
                      (assoc declaration
                             :relation-id :test/fragment-items
                             :attributes {:item/order "order_id"
                                          :item/price "price"}))
        conn        (d/create-conn
                      nil
                      {:customer/id {:db/valueType :db.type/long}
                       :customer/name {:db/valueType :db.type/string}}
                      {:kv-opts {:inmemory? true} :background-sampling? false})]
    (try (d/transact! conn
                      (mapv #(hash-map :customer/id %
                                       :customer/name (str "customer-" %))
                            (range 1 (inc customers))))
         (f conn orders items)
         (finally (d/close conn)))))

(def fragment-spending-query
  '[:find ?name (sum ?price) :with ?item :in $ $orders $items
    :where [?c :customer/id ?id] [?c :customer/name ?name]
    [$orders ?order :order/customer ?id] [$orders ?order :row/id ?order-id]
    [$items ?item :item/order ?order-id] [$items ?item :item/price ?price]])

(deftest mixed-spending-falls-back-for-ranking-and-having
  (fragment-fixture!
    3
    4
    (fn [conn orders items]
      (sql!
        (str
          "UPDATE "
          (table "fragment_items")
          (str " SET price=CASE WHEN order_id<=4 THEN 1 WHEN order_id<=8 THEN "
               "2 ELSE 3 END")))
      (let [queries [[(into fragment-spending-query
                            '[:order-by [1 :desc ?name :asc] :limit 1 :offset
                              1]) [["customer-2" 8.0000M]]]
                     [(into fragment-spending-query
                            '[:having [(< (sum ?price) 10M)] :order-by [1 :desc]
                              :limit 1]) [["customer-2" 8.0000M]]]
                     [(into fragment-spending-query
                            '[:having [(> (sum ?price) 5M)]
                              [(< (sum ?price) 10M)]
                              :keys name total :order-by [1 :desc] :limit 1])
                      [{:name "customer-2" :total 8.0000M}]]]]
        (doseq [relational?  [true false]
                fusion?      [true false]
                :let         [p #(pg/source %
                                            (assoc *profile*
                                                   :relational? relational?
                                                   :fusion? fusion?))
                              order-source (p orders)
                              item-source (p items)]
                [q expected] queries]
          (is (= expected (d/q q @conn order-source item-source))
              (pr-str [relational? fusion? q]))
          (is (zero? (:live-sessions (pg/statistics order-source))))
          (is (zero? (:live-sessions (pg/statistics item-source)))))
        (let [plan (d/explain {:run? false}
                              (ffirst queries)
                              @conn
                              (pg/source orders *profile*)
                              (pg/source items *profile*))]
          (is (zero? (read-rows plan)))
          (is (not (fragment-plan? plan))))))))

(deftest mixed-native-queries-delegate-sql-joins-and-grouped-spending
  (fragment-fixture!
    2
    100
    (fn [conn orders items]
      (let [p (fn [accepted enabled?]
                (pg/source accepted (assoc *profile* :relational? enabled?)))
            query fragment-spending-query
            expected #{["customer-1" 125.0000M] ["customer-2" 125.0000M]}
            actual (d/q query @conn (p orders true) (p items true))
            baseline (d/q query @conn (p orders false) (p items false))
            explained
            (d/explain {:run? true} query @conn (p orders true) (p items true))]
        (is (= expected (set actual) (set baseline)))
        (is (fragment-plan? explained))
        (is (= 2 (read-rows explained)))
        (is (= 1 (count (:cursors explained))))))))

(deftest fragment-key-batches-follow-the-declared-parameter-bound
  ;; Each key row adds parameters, so one statement can carry many more
  ;; keys than a lookup batch. The query's limits still bound every
  ;; statement. The default limits admit all 600 keys at once.
  (fragment-fixture!
    600
    1
    (fn [conn orders items]
      (let [query    {:find '[?name (sum ?price)]
                      :with '[?item]
                      :in '[$ $orders $items]
                      :where (vec (drop-while #(not= :where %)
                                              fragment-spending-query))}
            query    (update query :where (comp vec rest))
            narrow   (assoc query
                            :query-source
                            {:limits {:binding-rows 256
                                      :binding-bytes 2097152}})
            p        (pg/source orders *profile*)
            q        (pg/source items *profile*)
            expected (set (map #(vector (str "customer-" %) 1.2500M)
                               (range 1 601)))]
        (doseq [[query cursors] [[narrow 3] [query 1]]]
          (let [explained (d/explain {:run? true} query @conn p q)]
            (is (fragment-plan? explained))
            (is (= cursors (count (:cursors explained))))
            (is (= expected (set (d/q query @conn p q))))))
        (is (zero? (:live-sessions (pg/statistics p))))))))

(deftest many-fragment-keys-share-one-grouped-statement
  ;; Keys beyond one keyed statement are not sent: one statement groups the
  ;; partial aggregates by the join key, and the native side combines them.
  ;; Seven names share 600 keys, so every name combines many partials.
  (fragment-fixture!
    600
    1
    (fn [conn _ items]
      (sql! (str "UPDATE " (table "fragment_items") " SET price=order_id%5"))
      (d/transact!
        conn
        (mapv (fn [[c id]] {:db/id c :customer/name (str "group-" (mod id 7))})
              (d/q '[:find ?c ?id :where [?c :customer/id ?id]] @conn)))
      (let [base     {:in '[$ $items]
                      :where '[[?c :customer/id ?id] [?c :customer/name ?name]
                               [$items ?item :item/order ?id]
                               [$items ?item :item/price ?price]]
                      :query-source {:limits {:binding-rows 256}}}
            provider (fn [enabled?]
                       (pg/source items
                                  (assoc *profile* :relational? enabled?)))
            ;; Without ?item, equal prices of different keys are one value,
            ;; so partial sums cannot be added: those keys stay keyed.
            cases    [[(assoc base :find '[?name (count ?item)]) 1]
                      [(assoc base :find '[?name (sum ?price)] :with '[?item])
                       1]
                      [(assoc base
                              :find
                              '[?name (min ?price) (max ?price) (count ?item)])
                       1] [(assoc base :find '[?name (sum ?price)]) 3]]]
        (doseq [[query cursors] cases]
          (let [explained (d/explain {:run? true} query @conn (provider true))
                expected  (set (d/q query @conn (provider false)))]
            (is (fragment-plan? explained))
            (is (= cursors (count (:cursors explained))))
            (is (= 7 (count expected)))
            (is (= expected (set (d/q query @conn (provider true)))))))))))

(deftest bulk-reductions-stream-delegated-rows
  ;; A reduction receives delegated rows batch by batch, so neither the
  ;; result quota nor retained memory grows with the result.
  (sql! (str "CREATE TABLE "
             (table "bulk_rows")
             " (id bigint PRIMARY KEY, grp bigint, amount numeric(18,4))"))
  (sql! (str "INSERT INTO "
             (table "bulk_rows")
             " SELECT i, i%10, 1.2500 FROM generate_series(1,20000) i"))
  (let [rows    (pg/source
                  (pg/accept-mapping
                    (pg/discover *profile* [*schema* "bulk_rows"])
                    {:source-instance-id unit/source-id
                     :identity-attribute :row/id
                     :relation-id :test/bulk-rows
                     :attributes {:bulk/group "grp" :bulk/amount "amount"}})
                  ;; Pages beyond 2048 rows, admitted by a small row cap.
                  (assoc *profile* :fetch-size 4096 :max-row-bytes 256))
        small   {:limits {:result-rows 1000}}
        query   {:find '[?id ?amount]
                 :in '[$rows]
                 :query-source small
                 :where '[[$rows ?r :row/id ?id]
                          [$rows ?r :bulk/amount ?amount]]}
        ids     (assoc query :find '[[?id ...]])
        grouped {:find '[?g (sum ?amount)]
                 :with '[?r]
                 :in '[$rows]
                 :query-source small
                 :where '[[$rows ?r :bulk/group ?g]
                          [$rows ?r :bulk/amount ?amount]]}
        ordered (assoc query :order-by '[[?id :desc]] :limit 3 :query-source {})
        count+  (fn [n _] (inc n))]
    (is (thrown? Exception (d/q query rows)))
    (is (= 20000 (reduce count+ 0 (d/q-reducible query rows))))
    (is (= 200010000 (reduce + 0 (d/q-reducible ids rows))))
    (is (= 25000.0000M
           (reduce (fn [n [_ amount]] (+ n amount))
                   0M
                   (d/q-reducible query rows))))
    (is (= (set (d/q grouped rows))
           (reduce conj #{} (d/q-reducible grouped rows))))
    ;; A reduced value stops fetching and closes the cursor.
    (is (= :stop
           (reduce (fn [n _] (if (= 99 n) (reduced :stop) (inc n)))
                   0
                   (d/q-reducible query rows))))
    ;; The reducing function's own error reaches the caller.
    (is (= "rf failed"
           (try (reduce (fn [_ _] (throw (ex-info "rf failed" {})))
                        0
                        (d/q-reducible query rows))
                (catch Exception e (ex-message e)))))
    ;; Ordered windows and scalars reduce their ordinary result.
    (is (= [[20000 1.2500M] [19999 1.2500M] [19998 1.2500M]]
           (reduce conj [] (d/q-reducible ordered rows))))
    (is (= [20000]
           (reduce conj
                   []
                   (d/q-reducible
                     (assoc ids :find '[(count ?id) .] :query-source {})
                     rows))))
    (is (zero? (:live-sessions (pg/statistics rows))))))

(deftest mixed-fragment-aggregation-preserves-native-witnesses-and-find-with
  (fragment-fixture!
    2
    3
    (fn [conn orders items]
      (let [ids (d/q '[:find [?e ...] :where [?e :customer/id _]] @conn)]
        (d/transact! conn
                     (conj (mapv #(hash-map :db/id % :customer/name "shared")
                                 ids)
                           {:customer/id 1 :customer/name "shared"})))
      (let [base     {:in '[$ $orders $items]
                      :where '[[?c :customer/id ?id] [?c :customer/name ?name]
                               [$orders ?order :order/customer ?id]
                               [$orders ?order :row/id ?order-id]
                               [$items ?item :item/order ?order-id]
                               [$items ?item :item/price ?price]]}
            provider (fn [a enabled?]
                       (pg/source a (assoc *profile* :relational? enabled?)))
            cases    [[(assoc base :find '[?name (sum ?price)] :with '[?item])
                       #{["shared" 7.5000M]}]
                      [(assoc base :find '[?name (sum ?price)])
                       #{["shared" 1.2500M]}]
                      [(assoc base :find '[?name (sum ?price)] :with '[?c])
                       #{["shared" 3.7500M]}]
                      [(assoc base
                              :find '[?name (sum ?price)]
                              :with '[?c ?item]) #{["shared" 11.2500M]}]
                      [(assoc base :find '[(sum ?price) .] :with '[?item])
                       7.5000M]
                      [(assoc base :find '[(count ?item) .] :with '[?c]) 9]
                      [(assoc base :find '[?name (min ?price) (max ?price)])
                       #{["shared" 1.2500M 1.2500M]}]]]
        (doseq [[query expected] cases]
          (let [actual   (d/q query
                              @conn
                              (provider orders true)
                              (provider items true))
                baseline (d/q query
                              @conn
                              (provider orders false)
                              (provider items false))]
            (is (= expected
                   (if (coll? expected) (set actual) actual)
                   (if (coll? expected) (set baseline) baseline)))
            (is (fragment-plan? (d/explain {:run? false}
                                           query
                                           @conn
                                           (provider orders true)
                                           (provider items true))))))
        (doseq [find ['[?name ?order-id] '[[?name ...]]]
                :let [query    (assoc base :find find :with '[?c ?item])
                      actual   (d/q query
                                    @conn
                                    (provider orders true)
                                    (provider items true))
                      baseline (d/q query
                                    @conn
                                    (provider orders false)
                                    (provider items false))]]
          (is (= (frequencies baseline) (frequencies actual))))
        ;; Two different customer IDs contribute to the same native name
        ;; group.
        ;; A one-row binding budget cannot split that aggregate group
        ;; safely.
        (let [query     (assoc-in (ffirst cases)
                          [:query-source :limits :binding-rows]
                          1)
              explained (d/explain {:run? true}
                                   query
                                   @conn
                                   (provider orders true)
                                   (provider items true))]
          (is (not (fragment-plan? explained)))
          (is (= #{["shared" 7.5000M]}
                 (set (d/q query
                           @conn
                           (provider orders true)
                           (provider items true))))))))))

(deftest mixed-fragments-batch-many-customer-groups-without-transferring-orders
  (fragment-fixture!
    300
    100
    (fn [conn orders items]
      (let [profile (assoc *profile* :fetch-size 128)
            orders (pg/source orders profile)
            items (pg/source items profile)
            explained
            (d/explain {:run? true} fragment-spending-query @conn orders items)]
        (is (fragment-plan? explained))
        (is (= 300 (:result-rows explained)))
        (is (= 300 (read-rows explained)))
        (is (= 1 (count (:cursors explained))))
        (is (< (reduce +
                       (map #(get-in % [:metrics :external-requests])
                            (:cursors explained)))
               16))
        ;; Smaller binding limits split the groups across statements.
        (let [query     {:find '[?name (sum ?price)]
                         :with '[?item]
                         :in '[$ $orders $items]
                         :where (vec (rest (drop-while
                                             #(not= :where %)
                                             fragment-spending-query)))
                         :query-source {:limits {:binding-rows 256}}}
              explained (d/explain {:run? true} query @conn orders items)]
          (is (= 300 (:result-rows explained)))
          (is (= 2 (count (:cursors explained)))))
        (is (zero? (:live-sessions (pg/statistics orders))))))))

(deftest mixed-fragments-honor-native-filters-empty-prefixes-and-plan-only
  (fragment-fixture!
    2
    3
    (fn [conn orders items]
      (let [base        {:find '[?name (sum ?price)]
                         :with '[?item]
                         :in '[$ $orders $items]
                         :where '[[?c :customer/id ?id]
                                  [?c :customer/name ?name]
                                  [$orders ?order :order/customer ?id]
                                  [$orders ?order :row/id ?order-id]
                                  [$items ?item :item/order ?order-id]
                                  [$items ?item :item/price ?price]]}
            orders      (pg/source orders *profile*)
            items       (pg/source items *profile*)
            query       (update base :where conj '[(= ?name "customer-2")])
            empty-query (update base :where conj '[(= ?name "absent")])
            plan-only   (d/explain {:run? false} query @conn orders items)]
        (is (fragment-plan? plan-only))
        (is (empty? (:cursors plan-only)))
        (is (= #{["customer-2" 3.7500M]} (set (d/q query @conn orders items))))
        (is (empty? (d/q empty-query @conn orders items)))
        (is (empty? (:cursors
                      (d/explain {:run? true} empty-query @conn orders items))))
        (is (zero? (:live-sessions (pg/statistics orders))))))))

(deftest mixed-fragment-selectors-preserve-decimal-scale
  (sql! (str
          "CREATE TABLE "
          (table "decimal_selectors")
          " (id bigint PRIMARY KEY, customer numeric, amount numeric(18,4))"))
  (sql! (str "INSERT INTO "
             (table "decimal_selectors")
             " VALUES (1,1.0,10),(2,1.00,20),(3,10,30)"))
  (let [accepted (accept-relation "decimal_selectors"
                                  {:order/customer "customer"
                                   :order/amount "amount"})
        native   [[1 :customer/id 1.0M] [1 :customer/name "scale-one"]
                  [2 :customer/id 1.00M] [2 :customer/name "scale-two"]
                  [3 :customer/id 1E+1M] [3 :customer/name "negative-scale"]]
        query    '[:find ?name (sum ?amount) :with ?order :in $ $orders
                   :where [?c :customer/id ?id] [?c :customer/name ?name]
                   [$orders ?order :order/customer ?id]
                   [$orders ?order :order/amount ?amount]]
        provider (pg/source accepted *profile*)]
    (is (= #{["scale-one" 10.0000M] ["scale-two" 20.0000M]}
           (set (d/q query native provider))
           (set (d/q query
                     native
                     (pg/source accepted
                                (assoc *profile* :relational? false))))))
    (is (fragment-plan? (d/explain {:run? true} query native provider)))))

(def like-values
  ["" "Alpha" "alphabet" "βeta" "😀" "a\nb" "a%b" "a_b" "a!b" "a\\b"
   "x'; DROP TABLE x; --" "Downey Jr., Robert" "Downey Sr., Robert"
   "Robert Downey" "a\u0301b" "猫" "Alpha\nBeta" "!" "_" "%" "a" "a!" nil])

(defn like-fixture
  []
  (sql! (str "CREATE TABLE "
             (table "like_values")
             " (id bigint PRIMARY KEY, value text, short_value varchar(128))"))
  (with-open [stmt (.prepareStatement ^Connection *db*
                                      (str "INSERT INTO "
                                           (table "like_values")
                                           " VALUES (?,?,?)"))]
    (doseq [[i text] (map-indexed vector like-values)]
      (.setLong stmt 1 (inc i))
      (.setString stmt 2 text)
      (.setString stmt 3 text)
      (.addBatch stmt))
    (.executeBatch stmt))
  (let [accepted (accept-relation "like_values"
                                  {:like/value "value"
                                   :like/short "short_value"}
                                  {:identity-attribute :like/id})
        compiled (mapping/compile-logical-mapping accepted)]
    {:accepted accepted
     :facts (vec (mapcat (fn [[i text]]
                           (mapping/project-facts compiled
                                                  [(inc i)]
                                                  {:like/value text
                                                   :like/short text}))
                   (map-indexed vector like-values)))}))

(defn like-query
  [attribute call]
  {:find '[?id ?value]
   :in '[$p]
   :where [['$p '?e :like/id '?id] ['$p '?e attribute '?value] [call]]})

(deftest like-prefilters-preserve-native-pattern-semantics-and-reduce-reads
  (let [{:keys [accepted facts]} (like-fixture)]
    (doseq
      [fusion?   [true false]
       attribute [:like/value :like/short]
       :let      [provider (pg/source accepted
                                      (assoc *profile*
                                             :fusion? fusion?
                                             :relational? false
                                             :fetch-size 3))]
       pattern   ["%Downey%Robert%" "A%" "%" "_" "__" "a_b" "a%b" "%a%a%" ""
                  "a!%b" "a!_b" "a!!b" "a\\b" "!" "a!" "a!!!" "%\n%"
                  "%'; DROP TABLE x; --"]
       operator  '[like not-like]
       :let      [q (like-query attribute (list operator '?value pattern))]]
      (is (= (set (d/q q facts)) (set (d/q q provider)))
          (pr-str [fusion? attribute operator pattern]))
      (let [provider  (pg/source
                        accepted
                        (assoc *profile* :relational? false :fetch-size 1))
            q         (like-query :like/value '(like ?value "%Downey%Robert%"))
            explained (d/explain {:run? true} q provider)
            region    (first (:regions explained))]
        (is (= #{[12 "Downey Jr., Robert"] [13 "Downey Sr., Robert"]}
               (set (d/q q provider))))
        (is (= 2 (read-rows explained)))
        (is (some #(seq (:prefilters %)) (:steps region)))
        (is (some #(and (= :predicate (:kind %))
                        (= 'like (:function %)))
                  (:operators region)))
        (is (zero? (:live-sessions (pg/statistics provider)))))))
  (deftest unsupported-like-calls-remain-local-with-correct-results-and-errors
    (let [{:keys [accepted facts]} (like-fixture)
          provider (pg/source accepted (assoc *profile* :relational? false))]
      (doseq [call '[(like ?value "猫%") (like ?value "a|%b" {:escape \|})
                     (like ?value "A%" nil true) (like ?value "\u0000")]
              :let [q (like-query :like/value call)]]
        (is (= (set (d/q q facts)) (set (d/q q provider))) (pr-str call))
        (is (every? #(empty? (:prefilters %))
                    (mapcat :steps
                      (:regions (d/explain {:run? false} q provider))))))
      (let [q (update (like-query :like/value '(like "Alpha" ?value))
                      :where
                      conj
                      '[$p ?e :like/id 20])]
        (is (= #{[20 "%"]} (set (d/q q provider))))
        (is (= (set (d/q q facts)) (set (d/q q provider)))))
      (let [q {:find '[?id ?matches]
               :in '[$p]
               :where '[[$p ?e :like/id ?id] [$p ?e :like/value ?value]
                        [(like ?value "A%") ?matches]]}]
        (is (= (set (d/q q facts)) (set (d/q q provider))))
        (is (= 22 (count (d/q q provider)))))
      (let [q (like-query :like/value '(like ?value "%!x"))]
        (is (= :query-source/provider (category #(d/q q provider))))
        (is (zero? (:live-sessions (pg/statistics provider))))))))

(deftest
  prepared-string-counts-change-the-driving-access-without-changing-results
  (let [{:keys [accepted]} (like-fixture)]
    (sql! (str
            "INSERT INTO "
            (table "like_values")
            " (id,value) SELECT i,'filler' FROM generate_series(100,100099) i"))
    (sql!
      (str "CREATE TABLE " (table "filter_anchors") " (id bigint PRIMARY KEY)"))
    (sql! (str "INSERT INTO "
               (table "filter_anchors")
               " SELECT i FROM generate_series(1,50000) i"))
    (doseq [name ["filter_anchors" "like_values"]]
      (sql! (str "ANALYZE " (table name))))
    (let [anchors (accept-relation "filter_anchors"
                                   {}
                                   {:relation-id :test/filter-anchors
                                    :identity-attribute :anchor/id})
          q       '{:find [?name]
                    :in [$a $z]
                    :where [[$a ?a :anchor/id ?key] [$z ?z :like/id ?key]
                            [$z ?z :like/value ?name]
                            [(like ?name "%Downey%Robert%")]]}]
      (doseq [enabled? [true false]
              :let     [profile    (assoc *profile*
                                          :relational? false
                                          :filtered-statistics? enabled?)
                        a          (pg/source anchors profile)
                        z          (pg/source accepted profile)
                        e          (d/explain {:run? enabled?} q a z)
                        first-step (get-in e [:regions 0 :steps 0])]]
        (is (= (if enabled? '$z '$a) (:source first-step)))
        (when enabled?
          (is (= #{["Downey Jr., Robert"] ["Downey Sr., Robert"]}
                 (set (d/q q a z))))
          (is (= "postgres-explain-filtered-cardinality-v1"
                 (get-in first-step [:estimate :provenance :id])))
          (is (< (get-in first-step [:estimate :rows]) 50000.0))
          (is (pos? (get-in e [:regions 0 :estimation :requests])))
          (is (= 4 (read-rows e))))))))

(deftest estimate-preparation-is-read-only-bounded-and-scoped-to-its-request
  (let [{:keys [accepted]} (like-fixture)
        _                  (sql! (str "ANALYZE " (table "like_values")))
        provider           (pg/source accepted
                                      (assoc *profile* :relational? false))
        ctl                (control/create)
        request            (request provider ctl)
        session            (spi/-open-session provider request)
        clauses            [{:id 0
                             :kind :pattern
                             :terms '[[:var ?e] [:const :like/value]
                                      [:var ?value]]}
                            {:id 1
                             :kind :predicate
                             :operator :like
                             :semantics-version 1
                             :args '[[:var ?value] [:const "%Downey%Robert%"]]}]
        planning           (planning-request provider request clauses [])
        budget             {:max-requests 8 :max-elapsed-ns 1000000000}]
    (try
      (let [before (:external-requests (control/usage ctl))]
        (is (pos? (:probe-requests
                    (spi/-estimation-info provider session planning))))
        (is (= before (:external-requests (control/usage ctl))))
        (spi/-prepare-estimates provider session planning budget)
        (is (> (:external-requests (control/usage ctl)) before)))
      (let [before      (:external-requests (control/usage ctl))
            alternative (first (:alternatives
                                 (spi/-plan-source provider session planning)))]
        (is (= "postgres-explain-filtered-cardinality-v1"
               (get-in alternative [:estimate :provenance :id])))
        (is (= before (:external-requests (control/usage ctl))))
        (spi/-prepare-estimates provider session planning budget)
        (is (= before (:external-requests (control/usage ctl)))))
      (let [changed     (assoc-in planning [:clauses 1 :args 1] [:const "A%"])
            alternative (first (:alternatives
                                 (spi/-plan-source provider session changed)))]
        (is (= "postgres-catalog-cardinality-v1"
               (get-in alternative [:estimate :provenance :id]))))
      ;; Availability and projection are part of preparation, even when the
      ;; clauses and their estimate SQL have not changed.
      (let [projected (assoc planning :required-vars #{'?value})
            _         (spi/-estimation-info provider session projected)
            alternatives (:alternatives
                           (spi/-plan-source provider session projected))]
        (is (every? #(= ['?value] (mapv :variable (:columns %))) alternatives))
        (let [expanded (assoc planning
                              :required-vars #{'?e '?value}
                              :available-inputs
                              [{:variable '?e
                                :type (get-in (spi/-source-info provider)
                                              [:pattern-contract :attributes
                                               :like/value :entity-type])
                                :nullable? false}])
              expanded-alternatives
              (:alternatives (spi/-plan-source provider session expanded))]
          (is (some #(= :entity-lookup (get-in % [:access :kind]))
                    expanded-alternatives))
          (is (some #(contains? (set (map :variable (:columns %))) '?e)
                    expanded-alternatives))))
      ;; An unadmittable optional scratch estimate falls back without
      ;; consuming a request.
      (let [large  (assoc planning :max-alternatives 1000000)
            before (:external-requests (control/usage ctl))]
        (spi/-prepare-estimates provider session large budget)
        (is (= before (:external-requests (control/usage ctl))))
        (is (= "postgres-catalog-cardinality-v1"
               (get-in (first (:alternatives
                                (spi/-plan-source provider session large)))
                       [:estimate :provenance :id]))))
      (finally (spi/-close-session! session)))
    (is (= {:closed? true} @(:state session)))
    (is (released? ctl))
    (control/close! ctl)))

(deftest complete-plans-can-decline-optional-catalog-statistics
  (let [provider (source)]
    (doseq [estimates? [true false]]
      (let [ctl         (control/create)
            acquisition (assoc (request provider ctl)
                               :datalevin.query.source/estimates?
                               estimates?)
            session     (spi/-open-session provider acquisition)]
        (try (let [statistics (map #(deref (:statistics %))
                                   (vals (:views session)))]
               (is (if estimates?
                     (every? map? statistics)
                     (every? nil? statistics))))
             (finally (spi/-close-session! session) (control/close! ctl)))))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest explain-statistics-never-execute-the-statement
  (sql! (str "CREATE SEQUENCE " (table "not_executed")))
  (let [context {:profile (jdbc/profile! *profile*)
                 :connection *db*
                 :cancelled (atom false)}]
    (is (= 1.0
           (jdbc/explain-rows! context
                               {:sql "SELECT nextval(?::regclass)"
                                :params [(table "not_executed")]})))
    (is (= [false]
           (jdbc/query! context
                        :acquisition
                        (str "SELECT is_called FROM " (table "not_executed"))
                        []
                        #(.getBoolean ^java.sql.ResultSet % 1))))))

(deftest planner-counts-select-a-small-relation-before-a-large-scan
  (sql! (str "CREATE TABLE "
             (table "large_counts")
             " (id bigint PRIMARY KEY, selector bigint, label text)"))
  (sql! (str "INSERT INTO "
             (table "large_counts")
             " SELECT i,i%100,'row '||i FROM generate_series(1,10000) i"))
  (sql! (str "CREATE TABLE "
             (table "small_counts")
             " (id bigint PRIMARY KEY, selector bigint)"))
  (sql! (str "INSERT INTO " (table "small_counts") " VALUES (1,7)"))
  (doseq [name ["large_counts" "small_counts"]]
    (sql! (str "ANALYZE " (table name))))
  (let [large           (accept-relation "large_counts"
                                         {:large/selector "selector"
                                          :large/label "label"}
                                         {:relation-id :test/large-counts})
        small           (accept-relation "small_counts"
                                         {:small/selector "selector"}
                                         {:relation-id :test/small-counts})
        profile         (assoc *profile* :relational? false :fetch-size 128)
        q               '{:find [?label]
                          :in [$a $z]
                          :where [[$a ?l :large/selector ?selector]
                                  [$a ?l :large/label ?label]
                                  [$z ?s :small/selector ?selector]]}
        a               (pg/source large profile)
        z               (pg/source small profile)
        explained       (d/explain {:run? true} q a z)
        region          (first (:regions explained))
        [anchor lookup] (:steps region)]
    (is (= :cardinality (:selection region)))
    (is (= '$z (:source anchor)))
    (is (= 1.0 (get-in anchor [:estimate :rows])))
    (is (= '$a (:source lookup)))
    (is (= :value-lookup (get-in lookup [:access :kind])))
    (is (= 100.0 (get-in lookup [:estimate :rows-per-binding])))
    (is (= 101 (read-rows explained)))
    (is (= (set (map #(vector (str "row " %)) (range 7 10001 100)))
           (set (d/q q a z))))
    (let [legacy-profile (assoc profile :statistics? false)
          legacy         (d/explain {:run? false}
                                    q
                                    (pg/source large legacy-profile)
                                    (pg/source small legacy-profile))]
      (is (= :structural (get-in legacy [:regions 0 :selection])))
      (is (= '$a (get-in legacy [:regions 0 :steps 0 :source]))))
    (is (every? #(zero? (:live-sessions (pg/statistics %))) [a z]))))

(deftest live-counts-do-not-enter-the-accepted-schema-contract
  (let [accepted    *accepted*
        provider    (source {:relational? false})
        fingerprint (:definition-fingerprint (spi/-source-info provider))
        context     {:profile (jdbc/profile! *profile*)
                     :connection *db*
                     :cancelled (atom false)}]
    (sql! (str "ANALYZE " (table "orders")))
    (let [stats  (jdbc/statistics! context accepted)
          clause {:id 0
                  :kind :pattern
                  :terms '[[:var ?e] [:const :order/title] [:var ?title]]}]
      (is (= 4.0 (:rows stats)))
      (is (= 3.0
             (:rows (statistics/estimate accepted {:clauses [clause]} stats)))))
    (sql! (str "INSERT INTO "
               (table "orders")
               " (id,title) SELECT i,'new '||i FROM generate_series(5,104) i"))
    (sql! (str "ANALYZE " (table "orders")))
    (let [explanation (d/explain {:run? true}
                                 '[:find ?title :in $p :where
                                   [$p ?e :order/title ?title]]
                                 provider)]
      (is (= :cardinality (get-in explanation [:regions 0 :selection])))
      (is (< 102.9
             (get-in explanation [:regions 0 :steps 0 :estimate :rows])
             103.1))
      (is (= 103 (:result-rows explanation))))
    (is (= fingerprint (:definition-fingerprint (spi/-source-info provider))))
    (is (= accepted *accepted*))
    (let [ctl     (control/create)
          request (request provider ctl)
          session (spi/-open-session provider request)
          owned   (mapv :statistics (vals (:views session)))]
      (try (is (= [104.0] (mapv #(get @% :rows) owned)))
           (alternatives provider
                         session
                         request
                         [{:id 0
                           :kind :pattern
                           :terms '[[:var ?e] [:const :order/title]
                                    [:var ?title]]}]
                         [])
           (finally (spi/-close-session! session)))
      (is (every? #(nil? @%) owned))
      (is (released? ctl))
      (control/close! ctl))))

(deftest fragment-cursors-own-mutable-bindings-and-drop-them-on-close
  (sql! (str "CREATE TABLE "
             (table "byte_selectors")
             " (id bigint PRIMARY KEY, value bytea)"))
  (sql! (str "INSERT INTO "
             (table "byte_selectors")
             " VALUES (1,decode('01','hex')),(2,decode('02','hex'))"))
  (let [provider   (pg/source (accept-relation "byte_selectors"
                                               {:row/value "value"})
                              *profile*)
        ctl        (control/create)
        request    (request provider ctl)
        descriptor (spi/-source-info provider)
        columns    [{:variable '?group :type :long :nullable? false}
                    {:variable '?id :type :long :nullable? false}]
        planned    (spi/-plan-relational-fragment
                     provider
                     (merge request
                            {:mode :relational-fragment
                             :semantics-version 1
                             :sources [{:symbol '$p :descriptor descriptor}]
                             :bindings {}
                             :with []
                             :columns columns
                             :inputs
                             [{:variable '?key :type :bytes :nullable? false}
                              {:variable '?group :type :long :nullable? false}]

                             :find [{:kind :variable :variable '?group}
                                    {:kind :variable :variable '?id}]
                             :clauses [{:id 0
                                        :kind :pattern
                                        :source-symbol '$p
                                        :terms '[[:var ?e] [:const :row/value]
                                                 [:var ?key]]}
                                       {:id 1
                                        :kind :pattern
                                        :source-symbol '$p
                                        :terms '[[:var ?e] [:const :row/id]
                                                 [:var ?id]]}]}))
        _          (is (some? planned))
        session    (spi/-open-session provider request)
        key        (byte-array [1])]
    (try (let [cursor (spi/-open-relational-fragment-cursor
                        session
                        (merge (select-keys request
                                            [:control :query-id :spi-version
                                             :features :authorization
                                             :consistency :limits])
                               {:source-symbol '$p
                                :region-id 0
                                :scope-id (get-in descriptor [:scope :id])
                                :definition-fingerprint (:definition-fingerprint
                                                          descriptor)
                                :alternative-id "relational-fragment"
                                :plan (:plan planned)
                                :columns columns
                                :bindings [{:binding-id 0 :values [key 0]}]}))]
           (try (aset-byte key 0 (byte 2))
                (is (= [[0 1]]
                       (:rows (consume cursor ctl {:columns columns} false))))
                (finally (spi/-close-cursor! cursor)))
           (is (nil? @(:candidate cursor))))
         (finally (spi/-close-session! session)))
    (is (released? ctl))
    (control/close! ctl)))

(deftest relational-like-predicates-keep-unicode-escape-and-null-semantics
  (let [{:keys [accepted facts]} (like-fixture)
        provider (pg/source accepted *profile*)]
    (doseq [pattern ["A%" "%" "_" "__" "a_b" "a%b" "" "a!%b" "a!_b" "a!!b"
                     "a\\b" "!" "a!" "%\n%"]
            op      '[like not-like]
            :let    [q (assoc (like-query :like/value (list op '?value pattern))
                              :find '[(count ?value)]
                              :with '[?id])]]
      (is (= (set (d/q q facts)) (set (d/q q provider))) (pr-str [op pattern]))
      (is (relational-plan? (d/explain {:run? false} q provider))))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest disjunction-prefilters-are-advisory-complete-and-opt-in
  (let [{:keys [accepted facts]} (like-fixture)
        provider  (pg/source accepted (assoc *profile* :relational? false))
        legacy    (pg/source accepted
                             (assoc *profile*
                                    :relational? false
                                    :predicate-prefilters? false))
        query     (fn [calls]
                    {:find '[?id ?value]
                     :in '[$p]
                     :where (into '[[$p ?e :like/id ?id]
                                    [$p ?e :like/value ?value]]
                                  [(apply list 'or (map vector calls))])})
        q         (query '[(like ?value "A%") (like ?value "%Downey%")])
        explained (d/explain {:run? true} q provider)
        old       (d/explain {:run? true} q legacy)]
    (is (= (set (d/q q facts)) (set (d/q q provider)) (set (d/q q legacy))))
    (is (= 5 (read-rows explained)))
    (is (= 22 (read-rows old)))
    (is (some #(seq (:prefilters %)) (mapcat :steps (:regions explained))))
    (is (some #(= :union (:kind %)) (mapcat :operators (:regions explained))))
    (doseq [calls ['[(like ?value "A%") (like ?value "猫%")]
                   '[(like ?value "A%") (like ?value "a|%b" {:escape \|})]]
            :let  [q    (query calls)
                   plan (d/explain {:run? true} q provider)]]
      (is (= (set (d/q q facts)) (set (d/q q provider))))
      (is (= 22 (read-rows plan)))
      (is (every? #(empty? (:prefilters %)) (mapcat :steps (:regions plan)))))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest compound-filter-reduction-preserves-explicit-column-ordering
  (sql!
    (str
      "CREATE TABLE "
      (table "native_reduce")
      (str " (id bigint PRIMARY KEY, g bigint, v text COLLATE \"C\", w text "
           "COLLATE \"C\")")))
  (let [supplementary (String. (Character/toChars 0x10000))]
    (sql! (str "INSERT INTO "
               (table "native_reduce")
               " VALUES (1,1,'\uE000',NULL),(2,1,'"
               supplementary
               "',NULL),(3,2,NULL,NULL)"))
    (let [accepted (accept-relation "native_reduce"
                                    {:reduce/g "g" :reduce/v "v" :reduce/w "w"}
                                    {:identity-attribute :reduce/id})
          provider (pg/source accepted *profile*)
          fallback (pg/source accepted (assoc *profile* :relational? false))
          query    '{:find [(min ?v) (max ?v)]
                     :in [$p]
                     :where [[$p ?e :reduce/g ?g] [(= ?g 1)]
                             [$p ?e :reduce/v ?v] [(not-like ?v "skip%")]]
                     :query-source {:native-extrema
                                    {?v {:source $p :attribute :reduce/v}}}}
          expected #{["\uE000" supplementary]}]
      (is (= expected (set (d/q query provider)) (set (d/q query fallback))))
      (is (relational-plan? (d/explain {:run? true} query provider)))
      (is (not= expected (set (d/q (dissoc query :query-source) provider))))
      (let [query (assoc-in query
                    [:query-source :native-extrema '?v :attribute]
                    :reduce/w)]
        (is (= expected (set (d/q query provider))))
        (is (not (relational-plan? (d/explain {:run? false} query provider)))))
      (is (empty? (:cursors (d/explain {:run? false} query provider))))
      (is (= #{}
             (set (d/q (assoc query :where (conj (:where query) '[(= ?g 99)]))
                       provider))))
      (is (zero? (:live-sessions (pg/statistics provider)))))))

(deftest ascii-string-cutoffs-preserve-order-for-non-ascii-rows
  (let [{:keys [accepted facts]} (like-fixture)
        provider (pg/source accepted (assoc *profile* :relational? false))]
    (doseq
      [operator '[= not= < <= > >=]
       cutoff   ["" "A" "a" "~" "\u007f" "\uE000"]
       :let     [q (like-query :like/value (list operator '?value cutoff))]]
      (is (= (set (d/q q facts)) (set (d/q q provider)))
          (pr-str [operator cutoff])))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest native-reduction-rejects-nondeterministic-collations
  (when
    (with-open
      [stmt (.createStatement ^Connection *db*)
       rs
       (.executeQuery
         stmt
         (str "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_collation WHERE "
              "collprovider='i')"))]
      (.next rs)
      (.getBoolean rs 1))
    (sql! (str
            "CREATE COLLATION "
            (jdbc/relation [*schema* "fold_insensitive"])
            " (provider=icu, locale='und-u-ks-level2', deterministic=false)"))
    (sql! (str "CREATE TABLE "
               (table "fold_nondeterministic")
               " (id bigint PRIMARY KEY, v text COLLATE "
               (jdbc/relation [*schema* "fold_insensitive"])
               ")"))
    (sql! (str "INSERT INTO "
               (table "fold_nondeterministic")
               " VALUES (1,'a'),(2,'A')"))
    (let [provider (pg/source (accept-relation "fold_nondeterministic"
                                               {:row/value "v"})
                              *profile*)
          q        '{:find [(min ?v)]
                     :in [$p]
                     :where [[$p ?e :row/value ?v] [(not-like ?v "skip%")]]
                     :query-source {:native-extrema
                                    {?v {:source $p :attribute :row/value}}}}]
      (is (#{:query-source/invalid :query-source/unsupported}
           (category #(d/q q provider))))
      (is (zero? (:live-sessions (pg/statistics provider)))))))

(deftest whole-sql-preserves-binary-semantics-under-nondeterministic-collations
  (when
    (with-open
      [stmt (.createStatement ^Connection *db*)
       rs
       (.executeQuery
         stmt
         (str "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_collation WHERE "
              "collprovider='i')"))]
      (.next rs)
      (.getBoolean rs 1))
    (sql! (str
            "CREATE COLLATION "
            (jdbc/relation [*schema* "index_insensitive"])
            " (provider=icu, locale='und-u-ks-level2', deterministic=false)"))
    (sql! (str "CREATE TABLE "
               (table "index_values")
               " (id bigint PRIMARY KEY,v text COLLATE "
               (jdbc/relation [*schema* "index_insensitive"])
               ")"))
    (sql! (str "INSERT INTO "
               (table "index_values")
               " VALUES (1,'a'),(2,'A'),(3,'u'),(4,'U')"))
    (let [p (pg/source (accept-relation "index_values" {:row/value "v"})
                       (assoc *profile* :whole-query-mode :sql))]
      (doseq [[operator x n] [['= "a" 1] ['not= "a" 3] ['in ["a" "u" nil] 2]
                              ['not-in ["a" "u" nil] 2]]
              :let [q {:find '[(count ?v)]
                       :in '[$p]
                       :where [['$p '?e :row/value '?v]
                               [(list operator '?v x)]]}]]
        (is (= #{[n]} (set (d/q q p))))
        (is (relational-plan? (d/explain {:run? false} q p)))))))


(deftest bound-absence-matches-eav-with-null-values-and-missing-entities
  (doseq [relational? [true false]
          q ['[:find ?id :in $p :where [$p ?e :order/id ?id]
               (not [$p ?e :order/note _])]
             '[:find ?id :in $p :where (not [$p ?e :order/note _])
               [$p ?e :order/id ?id]]
             '[:find ?id :in $p :where [$p ?e :order/id ?id]
               (not-join [?e] [$p ?e :order/title ?local])]
             '[:find (count ?id) :in $p :where [$p ?e :order/id ?id]
               (not [$p ?e :order/note _])]
             '[:find (count ?id) :in $p :where [$p ?e :order/id ?id]
               (not-join [?id] [$p ?e :order/note _])]
             '[:find ?id :in $p :where [$p ?e :order/id ?id]
               (not [$p ?e :order/note "present"])]
             '[:find ?id :in $p :where [$p ?e :order/id ?id]
               (not-join [?e] [$p ?e :order/note ?v] [$p ?e :order/amount _])]]]
    (let [s (source {:relational? relational?})]
      (is (= (set (d/q q (eager))) (set (d/q q s))) (pr-str [relational? q]))
      (is (zero? (:live-sessions (pg/statistics s))))))
  (let [q         '[:find (count ?id) :in $p :where [$p ?e :order/id ?id]
                    (not [$p ?e :order/note _])]
        s         (source)
        explained (d/explain {:run? true} q s)]
    (is (= #{[2]} (d/q q s)))
    (is (relational-plan? explained))
    (is (= 1 (read-rows explained))))
  (let [type     (get-in *accepted* [:identity :type])
        keys     (mapv #(ref/entity-ref type [%]) [1 2 999])
        s        (source)
        q        '[:find ?e :in $p [?e ...] :where (not [$p ?e :order/note _])]
        anchored '[:find ?e :in $p [?e ...] :where [$p ?e :order/id _]
                   (not [$p ?e :order/note _])]]
    (is (= (set (map vector [(first keys) (last keys)])) (d/q q s keys)))
    (is (= #{[(first keys)]} (d/q anchored s keys)))
    (is (zero? (:live-sessions (pg/statistics s))))))

(deftest absence-over-captured-views-and-present-falsey-values
  (sql! (str "CREATE TABLE "
             (table "absence_values")
             " (id bigint PRIMARY KEY, n bigint, b boolean, s text)"))
  (sql! (str "INSERT INTO "
             (table "absence_values")
             " VALUES (1,NULL,NULL,NULL),(2,0,FALSE,''),(3,1,TRUE,'present')"))
  (sql! (str "CREATE VIEW " (table "absence_view")
             " AS SELECT * FROM " (table "absence_values")))
  (doseq [relation ["absence_values" "absence_view"]]
    (let [accepted (pg/accept-mapping
                     (pg/discover *profile* [*schema* relation])
                     (cond-> {:source-instance-id unit/source-id
                              :relation-id :tests/absence
                              :identity-attribute :row/id
                              :attributes {:row/n "n" :row/b "b" :row/s "s"}}
                       (= relation "absence_view") (assoc :key-columns ["id"])))
          s        (pg/source accepted *profile*)]
      (doseq [attribute [:row/n :row/b :row/s]
              :let      [q {:find '[(count ?id)]
                            :in '[$p]
                            :where [['$p '?e :row/id '?id]
                                    (list 'not ['$p '?e attribute '_])]}]]
        (is (= #{[1]} (set (d/q q s))))
        (is (= (= relation "absence_values")
               (boolean (relational-plan? (d/explain {:run? false} q s))))))
      (is (zero? (:live-sessions (pg/statistics s)))))))


(deftest exact-absence-plans-admit-larger-graphs-with-native-text-extrema
  (let [aliases  (mapv #(symbol (str "$p" %)) (range 9))
        provider (source)
        query    {:find '[(min ?title)]
                  :in aliases
                  :where (into [['$p0 '?e :order/title '?title]
                                '(not [$p0 ?e :order/note _])]
                               (map #(vector % '?e :order/id '_))
                               aliases)
                  :query-source {:native-extrema {'?title {:source '$p0
                                                           :attribute
                                                           :order/title}}}}
        plan     (apply d/explain {:run? true} query (repeat 9 provider))]
    (is (relational-plan? plan))
    (is (= #{["Alpha"]} (apply d/q query (repeat 9 provider))))
    (is (= 1 (read-rows plan)))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest scoped-or-inputs-survive-source-projection-without-filter-hints
  (let
    [base '[[$p ?e :order/id ?id] [$p ?e :order/status ?status]]
     queries
     [(query
        '[?id]
        (conj
          base
          '(or-join [[?status]] [(like ?status "p%")] [(like ?status "h%")])))
      (query
        '[?id]
        (conj base
              '(or-join [[?status]] [(= ?status "paid")] [(= ?status "held")])))
      (query
        '[?id]
        (conj base
              '(or-join
                 [[?status ?id]]
                 [(= ?status "held")]
                 (and [(= ?status "paid")] [(> ?id 2)]))))
      (query
        '[?id]
        (into
          base
          '[[$p ?e :order/note ?note]
            (or-join [[?status]] [(= ?status "paid")] [(= ?status "held")])
            (or-join
              [[?note]]
              [(like ?note "pre%")]
              [(like ?note "other%")])]))]]
    ;; These columns are only consumed inside the scoped OR bodies. No hint
    ;; or whole-query SQL plan may supply the dependency accidentally.
    (doseq [fusion? [true false]
            :let    [provider (source {:fusion? fusion?
                                       :relational? false
                                       :predicate-prefilters? false})]
            q       queries]
      (is (= (d/q q (eager)) (d/q q provider)) (pr-str [fusion? q]))
      (is (zero? (:live-sessions (pg/statistics provider)))))
    (let [plan (d/explain {:run? false}
                          (second queries)
                          (source {:predicate-prefilters? false
                                   :relational? false}))]
      (is (some #(= :union (:kind %)) (mapcat :operators (:regions plan)))))))

(deftest scoped-or-outputs-retain-unprojected-source-join-keys
  (let [q
        '[:find (count ?title) . :in $p $seed :where
          (or-join
            [?status]
            (and [$seed ?seed :order/id 1] [$seed ?seed :order/status ?status]))
          [$p ?e :order/status ?status]
          [$p ?e :order/title ?title]]

        facts (eager)
        provider (source {:relational? false})
        requested (atom nil)
        observed (reify
                   spi/IQuerySource
                   (-source-info [_] (spi/-source-info provider))
                   (-open-session [_ request]
                     (spi/-open-session provider request))
                   (-plan-source [_ session request]
                     (reset! requested (:required-vars request))
                     (spi/-plan-source provider session request)))]
    (is (= 2 (d/q q facts facts) (d/q q observed provider)))
    (is (contains? @requested '?status))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest bound-scalar-unions-delegate-complete-boolean-filters
  (let
    [base '[[$p ?e :order/id ?id] [$p ?e :order/status ?status]
            [$p ?e :order/title ?title] [$p ?other :order/id ?id]]
     alternatives
     ['(or-join
         [[?status ?title]]
         [(= ?status "held")]
         (and [(= ?status "paid")] [(like ?title "A%")]))
      '(or-join
         [[?status ?title ?id]]
         [(= ?status "held")]
         (and
           [(= ?status "paid")]
           (or-join [[?title ?id]] [(like ?title "A%")] [(> ?id 1)])))
      ;; Overlapping branches must not duplicate aggregate witnesses.
      '(or-join [[?status ?title]] [(= ?status "paid")] [(like ?title "A%")])]

     provider (source)]
    (doseq [alternative alternatives
            find        ['[?id] '[(count ?id)] '[(min ?id) (max ?id)]]
            :let        [q    (query find (conj base alternative))
                         plan (d/explain {:run? true} q provider)]]
      (is (relational-plan? plan))
      (is (= (set (d/q q (eager))) (set (d/q q provider))))
      (is (zero? (:live-sessions (pg/statistics provider)))))
    (let [q (assoc (query '[?id] (conj base (first alternatives)))
                   :in
                   '[$p ?wanted])
          q (update q :where conj '[(= ?id ?wanted)])]
      (is (relational-plan? (d/explain {:run? false} q provider 1)))
      (is (= #{[1]} (d/q q provider 1))))
    (doseq
      [alternative
       ['(or-join
           [[?status ?title ?e]]
           [(= ?status "held")]
           (and [$p ?e :order/note ?note] [(like ?note "pre%")]))
        '(or-join [[?status ?id]] [(= ?status "paid")] [(even? ?id)])]

       :let [q (query '[?id] (conj base alternative))]]
      (is (not (relational-plan? (d/explain {:run? false} q provider))))
      (is (= (d/q q (eager)) (d/q q provider))))))

(defn optional-fact
  [source entity attribute variable]
  (list 'or-join
        [[entity] variable]
        (list 'and [source entity attribute variable])
        (list 'and
              (list 'not-join [entity] [source entity attribute '_])
              [(list 'ground [nil]) [variable]])))

(deftest scalar-boolean-filters-over-optional-nulls-retain-core-semantics
  (let
    [provider (source)
     q {:find '[(count ?id)]
        :in '[$p]
        :where '[[$p ?e :order/id ?id] [$p ?e :order/status ?status]]}
     q
     (update
       q
       :where
       into
       [(optional-fact '$p '?e :order/note '?note)
        '(or-join
           [[?note ?status]]
           [(= ?status "paid")]
           [(not= ?note "present")])])]
    ;; Core not= accepts absent/nil; SQL NULL <> text is unknown.
    (is (not (relational-plan? (d/explain {:run? false} q provider))))
    (is (= #{[4]} (set (d/q q provider))))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest independent-nullable-extrema-and-projections
  (sql! (str "CREATE TABLE "
             (table "nullable_extrema")
             " (id bigint PRIMARY KEY, a text COLLATE \"C\", b bigint)"))
  (sql!
    (str "INSERT INTO "
         (table "nullable_extrema")
         " VALUES (1,'Alpha',NULL),(2,'Zulu',1990),(3,NULL,2000),(4,NULL,NULL),"
         "(5,'\uE000',NULL),(6,'"
         (String. (Character/toChars 0x10000))
         "',1980)"))
  (let [accepted (pg/accept-mapping (pg/discover *profile*
                                                 [*schema* "nullable_extrema"])
                                    {:source-instance-id unit/source-id
                                     :relation-id :test/nullable-extrema
                                     :identity-attribute :row/id
                                     :attributes {:row/a "a" :row/b "b"}})
        base     {:find '[(min ?a) (min ?b)]
                  :in '[$p]
                  :where [['$p '?e :row/id '?id]
                          (optional-fact '$p '?e :row/a '?a)
                          (optional-fact '$p '?e :row/b '?b)]
                  :query-source {:ignore-nil-extrema '#{?a ?b}
                                 :native-extrema {'?a {:source '$p
                                                       :attribute :row/a}}}}]
    (doseq [relational? [true false]
            [predicate expected]
            [['(<= ?id 4) #{["Alpha" 1990]}] ['(= ?id 1) #{["Alpha" nil]}]
             ['(= ?id 3) #{[nil 2000]}] ['(= ?id 4) #{[nil nil]}]
             ['(> ?id 99) #{}] ['(>= ?id 5) #{["\uE000" 1980]}]]

            :let        [provider (pg/source
                                    accepted
                                    (assoc *profile* :relational? relational?))
                         q        (update base :where conj [predicate])]]
      (is (= expected (set (d/q q provider))) (pr-str [relational? predicate]))
      (is (zero? (:live-sessions (pg/statistics provider)))))
    (let [provider (pg/source accepted *profile*)
          q        (update base :where conj '[(<= ?id 4)])
          tuples   (-> q
                       (assoc :find '[?a ?b])
                       (update :query-source dissoc
                               :native-extrema :ignore-nil-extrema))]
      (is (relational-plan? (d/explain {:run? true} q provider)))
      (is (= #{["Alpha" nil] ["Zulu" 1990] [nil 2000] [nil nil]}
             (set (d/q tuples provider))))
      (is (relational-plan? (d/explain {:run? true} tuples provider))))
    (let [provider (pg/source accepted *profile*)
          q        (-> base
                       (assoc :find '[(min ?b)])
                       (update :query-source dissoc
                               :native-extrema :ignore-nil-extrema)
                       (update :where conj '[(<= ?id 4)]))]
      (is (= #{[nil]} (set (d/q q provider))))
      (is (not (relational-plan? (d/explain {:run? false} q provider)))))))


(deftest
  nullable-projection-guards-keep-unrepresented-defaults-and-predicates-in-core
  (let [base     {:find '[?id ?note]
                  :in '[$p]
                  :where [['$p '?e :order/id '?id]
                          (optional-fact '$p '?e :order/note '?note)]}
        q        (update base :where conj '[(not= ?note "present")])
        provider (source)]
    (is (= #{[1 nil] [3 nil]} (d/q q provider)))
    (is (not (relational-plan? (d/explain {:run? false} q provider))))
    (let
      [different-default
       (list 'or-join
             '[[?e] ?note]
             '(and [$p ?e :order/note ?note])
             '(and
                (not-join [?e] [$p ?e :order/note _])
                [(ground ["fallback"]) [?note]]))

       q (assoc base :where [['$p '?e :order/id '?id] different-default])]
      (is (= #{[1 "fallback"] [2 "present"] [3 "fallback"] [4 "present"]}
             (d/q q provider)))
      (is (not (relational-plan? (d/explain {:run? false} q provider)))))))


(deftest nullable-numeric-and-time-projections-use-sql-and-captured-fallback
  (sql! (str "CREATE VIEW " (table "nullable_orders")
             " AS SELECT * FROM " (table "orders")))
  (doseq [relation ["orders" "nullable_orders"]
          :let     [accepted (pg/accept-mapping
                               (pg/discover *profile* [*schema* relation])
                               (cond-> {:source-instance-id unit/source-id
                                        :relation-id :test/nullable-orders
                                        :identity-attribute :row/id
                                        :attributes {:row/note "note"
                                                     :row/amount "amount"
                                                     :row/stamp "stamp"}}
                                 (= relation "nullable_orders")
                                 (assoc :key-columns ["id"])))
                    provider (pg/source accepted *profile*)
                    q        {:find '[(min ?note) (min ?amount) (min ?stamp)]
                              :in '[$p]
                              :where
                              [['$p '?e :row/id '?id] '[(<= ?id 2)]
                               (optional-fact '$p '?e :row/note '?note)
                               (optional-fact '$p '?e :row/amount '?amount)
                               (optional-fact '$p '?e :row/stamp '?stamp)]

                              :query-source
                              {:ignore-nil-extrema '#{?note ?amount ?stamp}
                               :native-extrema {'?note {:source '$p
                                                        :attribute :row/note}}}}
                    stamp    (Instant/parse "2026-10-20T12:34:56.123456Z")
                    tuples   (-> q
                                 (assoc :find '[?note ?amount ?stamp])
                                 (update :query-source dissoc
                                         :native-extrema :ignore-nil-extrema))]]
    (is (= #{["present" 10.2500M stamp]} (set (d/q q provider))))
    (is (= #{[nil 10.2500M stamp] ["present" nil nil]}
           (set (d/q tuples provider))))
    (is (= (= relation "orders")
           (boolean (relational-plan? (d/explain {:run? false} q provider)))))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest nullable-extrema-window-preserves-its-policy-and-invalid-values-fail
  (let [q        {:find '[(min ?amount)]
                  :in '[$p]
                  :where [['$p '?e :order/id '?id]
                          (optional-fact '$p '?e :order/amount '?amount)]
                  :limit 1
                  :query-source {:ignore-nil-extrema '#{?amount}}}
        provider (source)]
    (is (= #{[10.2500M]} (set (d/q q provider))))
    (is (= #{[nil]} (set (d/q (update q :where conj '[(= ?id 2)]) provider))))
    (is (relational-plan? (d/explain {:run? false} q provider))))
  (sql! (str "INSERT INTO " (table "orders") " (id,amount) VALUES (9,'NaN')"))
  (doseq [relational? [true false]
          :let        [q        {:find '[(min ?amount)]
                                 :in '[$p]
                                 :where [['$p '?e :order/id '?id]
                                         (optional-fact '$p
                                                        '?e
                                                        :order/amount
                                                        '?amount)]
                                 :query-source {:ignore-nil-extrema
                                                '#{?amount}}}
                       provider (source {:relational? relational?})]]
    (is (= :query-source/invalid (category #(d/q q provider))))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(defn- summary-fixture!
  [profile]
  (doseq
    [ddl
     [(str
        "CREATE TABLE "
        (table "summary_value")
        (str " (id integer PRIMARY KEY, owner integer, v text, n numeric, "
             "stamp timestamptz)"))
      (str "CREATE TABLE "
           (table "summary_bridge")
           " (id integer PRIMARY KEY, value_id integer, owner integer)")
      (str "CREATE TABLE "
           (table "summary_root")
           " (id integer PRIMARY KEY, v text)")
      (str
        "INSERT INTO "
        (table "summary_value")
        (str " VALUES "
             "(1,10,'z',1,'2020-01-01'),(2,10,'a','NaN','infinity'),(3,20,'q',2"
             ",'2020-01-01'),(4,30,NULL,3,'2020-01-01'),(5,NULL,'0',4,'2020-01-"
             "01'),(6,40,'abcdefghijklmnop',5,'2020-01-01'),(7,50,'zzz','NaN','"
             "2020-01-01'),(8,50,'a',0,'2020-01-01')"))
      (str "INSERT INTO "
           (table "summary_bridge")
           " VALUES (1,1,10),(2,2,10),(3,2,10),(4,1,20),(5,4,30),(6,2,NULL)")
      (str
        "INSERT INTO "
        (table "summary_root")
        (str " VALUES "
             "(10,'z'),(20,'a'),(30,'b'),(40,'abcdefghijklmnop'),(50,'c'),(60,'"
             "empty')"))]]
    (sql! ddl))
  (mapv (fn [[relation attributes]]
          (pg/source (pg/accept-mapping (pg/discover *profile*
                                                     [*schema* relation])
                                        {:source-instance-id unit/source-id
                                         :relation-id (keyword "test" relation)
                                         :identity-attribute :row/id
                                         :attributes attributes})
                     profile))
        [["summary_value"
          {:value/owner "owner"
           :value/text "v"
           :value/number "n"
           :value/stamp "stamp"}]
         ["summary_bridge" {:bridge/value "value_id" :bridge/owner "owner"}]
         ["summary_root" {:root/text "v"}]]))

(defn- summary-query
  [bridge?]
  {:find '[(min ?a) (min ?b)]
   :in (if bridge? '[$v $bridge $r] '[$v $r])
   :where (into '[[$v ?v :value/text ?a] [$r ?r :root/text ?b]
                  [$r ?r :row/id ?owner]]
                (if bridge?
                  '[[$v ?v :row/id ?vid] [$bridge ?e :bridge/value ?vid]
                    [$bridge ?e :bridge/owner ?owner]]
                  '[[$v ?v :value/owner ?owner]]))
   :query-source {:native-extrema {'?a {:source '$v :attribute :value/text}
                                   '?b {:source '$r :attribute :root/text}}}})

(deftest native-min-summary-preserves-values-presence-and-invalid-witnesses
  (let [statements  (atom [])
        url         (:jdbc-url *profile*)
        pool        (data-source #(intercepted-connection
                                    url
                                    (fn [s] (swap! statements conj s) s)))
        profile     (-> *profile*
                        (dissoc :jdbc-url)
                        (assoc :data-source pool :whole-query-mode :sql))
        [v _ r :as providers] (summary-fixture! profile)
        base        (summary-query false)
        run         (fn [q] (reset! statements []) (set (d/q q v r)))
        summarized? #(some (fn [s] (.contains ^String s "__dtlv_summary_key"))
                           @statements)]
    (is (= #{["a" "a"]} (run base)))
    (is (summarized?))
    (doseq [[extra expected] [['[[(= ?owner 30)]] #{}] ['[[(= ?owner 60)]] #{}]
                              ['[[(= ?b "z")] [(= ?a "a")]] #{["a" "z"]}]
                              ['[[(= ?owner 10)] [(= ?a "z")]] #{["z" "z"]}]]]
      (is (= expected (run (update base :where into extra))))
      (is (summarized?)))
    ;; A non-minimal witness still carries an invalid numeric/timestamp
    ;; effect.
    (doseq [[attribute owner] [[:value/number 50] [:value/stamp 10]]]
      (let [q (update base
                      :where
                      into
                      [['$v '?v attribute '?invalid]
                       [(list '= '?owner owner)]])]
        (is (= :query-source/invalid (category #(run q))))
        (is (not (summarized?)))))
    (doseq [p providers] (is (zero? (:live-sessions (pg/statistics p)))))))

(deftest
  binary-min-summary-rechecks-unmapped-physical-columns-without-statistics
  (let [statements  (atom [])
        url         (:jdbc-url *profile*)
        pool        (data-source #(intercepted-connection
                                    url
                                    (fn [s] (swap! statements conj s) s)))
        profile     (-> *profile*
                        (dissoc :jdbc-url)
                        (assoc :data-source pool
                               :whole-query-mode :sql
                               :statistics? false))
        providers   (summary-fixture! profile)
        q           (summary-query true)
        run         #(do (reset! statements []) (set (apply d/q q providers)))
        summarized? #(some (fn [s] (.contains ^String s "__dtlv_summary_key"))
                           @statements)]
    (is (= #{["a" "a"]} (run)))
    (is (summarized?))
    ;; The accepted mapping still has three columns. Eligibility must
    ;; inspect the complete catalog on the next acquisition, including
    ;; unmapped fields.
    (sql! (str "ALTER TABLE "
               (table "summary_bridge")
               " ADD COLUMN unmapped integer"))
    (is (= #{["a" "a"]} (run)))
    (is (not (summarized?)))
    (doseq [p providers] (is (zero? (:live-sessions (pg/statistics p)))))))

(defn placement-source
  [site name attributes]
  (let [profile (assoc *profile* :compute-context-id site)
        mapping (accept-relation name
                                 attributes
                                 {:source-instance-id (UUID/nameUUIDFromBytes
                                                        (.getBytes (str site)
                                                                   "UTF-8"))
                                  :relation-id (keyword "placement" name)
                                  :identity-attribute :row/identity}
                                 profile)]
    (pg/source mapping profile)))

(deftest federated-placement-preserves-witnesses-and-correlated-inputs
  (sql! (str
          "CREATE TABLE "
          (table "sale")
          " (id bigint PRIMARY KEY, b bigint, s bigint, amount numeric(12,2))"))
  (sql! (str "INSERT INTO "
             (table "sale")
             " VALUES (1,1,2,5),(2,1,2,5),(3,2,1,9),(4,2,2,11)"))
  (sql! (str "CREATE TABLE " (table "buyer") " (id bigint PRIMARY KEY,g text)"))
  (sql! (str "INSERT INTO " (table "buyer") " VALUES (1,'yes'),(2,'no')"))
  (sql!
    (str "CREATE TABLE " (table "supplier") " (id bigint PRIMARY KEY,g text)"))
  (sql! (str "INSERT INTO " (table "supplier") " VALUES (2,'yes'),(1,'no')"))
  (let [attrs      {:sale/id "id" :sale/b "b" :sale/s "s" :sale/amount "amount"}
        sale       (placement-source :test/sales "sale" attrs)
        buyer      (placement-source :test/buyers
                                     "buyer"
                                     {:dim/id "id" :dim/g "g"})
        supplier   (placement-source :test/suppliers
                                     "supplier"
                                     {:dim/id "id" :dim/g "g"})
        policy     (fn [q & args]
                     (mapv :policy
                           (:regions (apply d/explain {:run? false} q args))))
        star       '{:find [(sum ?amount)]
                     :with [?row]
                     :in [$b $f $s]
                     :where [[$b ?buyer :dim/id ?b] [$b ?buyer :dim/g "yes"]
                             [$s ?supplier :dim/id ?s]
                             [$s ?supplier :dim/g "yes"] [$f ?row :sale/b ?b]
                             [$f ?row :sale/s ?s]
                             [$f ?row :sale/amount ?amount]]}
        ranges     '{:find [?id]
                     :in [$f [[?b ?lo ?hi]]]
                     :where [[$f ?row :sale/b ?b] [$f ?row :sale/s ?s]
                             [$f ?row :sale/id ?id] [(< ?lo ?s)] [(< ?s ?hi)]]}
        inputs     [[1 0 2] [1 2 4] [2 0 2] [2 6 9] [2 0 2]]
        exists     '{:find [?g (count-distinct ?buyer)]
                     :in [$b $f]
                     :where [[$b ?buyer :dim/id ?b] [$b ?buyer :dim/g ?g]
                             [$f ?sale :sale/b ?b] [$f ?sale :sale/s 2]]}
        arithmetic '{:find [?b (sum ?v) ?g]
                     :with [?sale]
                     :in [$b $f]
                     :where [[$b ?buyer :dim/id ?b] [$b ?buyer :dim/g ?g]
                             [$f ?sale :sale/b ?b] [$f ?sale :sale/amount ?a]
                             [(- 1 ?a) ?v]]}]
    (is (= [:semijoin-reduction] (policy star buyer sale supplier)))
    (is (= #{[10M]} (set (d/q star buyer sale supplier))))
    (let [correlated (update star
                             :where
                             #(mapv (fn [clause]
                                      (if (= "yes" (peek clause))
                                        (conj (pop clause) '?g)
                                        clause))
                                    %))]
      (is (not-any? #{:semijoin-reduction}
                    (policy correlated buyer sale supplier)))
      (is (= #{[19M]} (set (d/q correlated buyer sale supplier)))))
    (is (= #{[3]} (set (d/q ranges sale inputs))))
    (is (some #{:relational-fragment-v1} (policy ranges sale inputs)))
    (let [filtered (update ranges :where conj '[(> ?lo 1)])]
      (is (empty? (d/q filtered sale inputs)))
      (is (not-any? #{:relational-fragment-v1} (policy filtered sale inputs))))
    (is (= [:costed-site-join] (policy exists buyer sale)))
    (is (= #{["yes" 1] ["no" 1]} (set (d/q exists buyer sale))))
    (is (= [:costed-site-join] (policy arithmetic buyer sale)))
    (is (= #{[1 -8M "yes"] [2 -18M "no"]} (set (d/q arithmetic buyer sale))))
    (let [other  (placement-source :test/other-channel "sale" attrs)
          branch (fn [alias n]
                   (list 'and
                         [alias '?row :sale/b '?b]
                         [alias '?row :sale/amount '?a]
                         [alias '?row :sale/id '?id]
                         [(list 'ground n) '?tag]))
          union  (fn [t] [(list 'or-join
                                '[?b ?a ?id ?tag]
                                (branch '$f 0)
                                (branch '$g t))])
          q      {:find '[?b (sum ?a)]
                  :with '[?tag ?id]
                  :in '[$f $g]
                  :where (union 1)}]
      (is (= [:distributed-sum] (policy q sale other)))
      (is (= #{[1 20M] [2 40M]} (set (d/q q sale other))))
      (doseq [overlapping [(assoc q :with '[?id]) (assoc q :where (union 0))]]
        (is (not-any? #{:distributed-sum} (policy overlapping sale other)))
        (is (= #{[1 10M] [2 20M]} (set (d/q overlapping sale other)))))
      (is (every? #(zero? (:live-sessions (pg/statistics %)))
                  [sale buyer supplier other])))
    (sql! (str "INSERT INTO "
               (table "buyer")
               " SELECT i,'yes' FROM generate_series(3,8195) i"))
    (let [buyer (binding [*profile* (assoc *profile* :fetch-size 128)]
                  (placement-source :test/buyers
                                    "buyer"
                                    {:dim/id "id" :dim/g "g"}))
          plan  (d/explain {:run? true} star buyer sale supplier)]
      (is (= ['?s] (get-in plan [:regions 0 :placement :applied-keys])))
      (is (= #{[10M]} (set (d/q star buyer sale supplier)))))))

(deftest existence-placement-prices-a-small-and-a-large-target
  (sql!
    (str "CREATE TABLE " (table "driver") " (id bigint PRIMARY KEY, g text)"))
  (sql! (str "INSERT INTO "
             (table "driver")
             " SELECT i,'g' FROM generate_series(1,25) i"))
  (sql!
    (str "CREATE TABLE " (table "target") " (id bigint PRIMARY KEY, k bigint)"))
  (sql! (str "INSERT INTO "
             (table "target")
             " SELECT i,i FROM generate_series(1,25) i"))
  (sql! (str "CREATE INDEX ON " (table "target") " (k)"))
  (sql! (str "ANALYZE " (table "driver")))
  (let [a     (placement-source :test/left "driver" {:a/k "id" :a/g "g"})
        b     (placement-source :test/right "target" {:b/k "k"})
        q     '{:find [?g (count-distinct ?e)]
                :in [$a $b]
                :where [[$a ?e :a/g ?g] [$a ?e :a/k ?k] [$b ?f :b/k ?k]]
                :query-source {:planning {:link-rtt-ns 10000
                                          :transfer-ns-per-byte 2
                                          :estimate-max-requests 8
                                          :estimate-budget-ms 1000}}}
        check (fn [mode n]
                (sql! (str "ANALYZE " (table "target")))
                (is (= #{["g" n]} (set (d/q q a b))))
                (let [placement (get-in (d/explain {:run? true} q a b)
                                        [:regions 0 :placement])]
                  (is (= mode (:mode placement)) (pr-str placement))))]
    (check :independent 25)
    (sql! (str "INSERT INTO "
               (table "target")
               " SELECT i,i FROM generate_series(26,10000) i"))
    (check :bound 25)
    (sql! (str "ALTER TABLE " (table "target")
               " ADD COLUMN due date DEFAULT '2001-01-01', "
               "ADD COLUMN arrived date DEFAULT '2001-01-02'"))
    (let [dates (placement-source :test/right
                                  "target"
                                  {:b/k "k" :b/due "due" :b/arrived "arrived"})
          q     (update q
                        :where
                        into
                        '[[$b ?f :b/due ?due] [$b ?f :b/arrived ?arrived]
                          [(< ?due ?arrived)]])]
      (is (= #{["g" 25]} (set (d/q q a dates))))
      ;; A finite matching witness for key 1 must not hide an invalid
      ;; second witness.
      (sql! (str "INSERT INTO "
                 (table "target")
                 " VALUES (10001,1,'2001-01-01','infinity')"))
      (is (= :query-source/invalid (category #(d/q q a dates))))
      (is (zero? (:live-sessions (pg/statistics dates)))))))

(deftest native-extremum-across-an-integer-reference-domain
  (sql! (str "CREATE TABLE "
             (table "selected")
             " (id bigint PRIMARY KEY, bucket bigint, movie bigint)"))
  (sql! (str "CREATE TABLE "
             (table "bucket")
             " (id bigint PRIMARY KEY, enabled boolean)"))
  (sql! (str "INSERT INTO "
             (table "selected")
             " VALUES (1,1,1),(2,1,2),(3,1,2),(4,1,99),(5,2,3)"))
  (sql! (str "INSERT INTO " (table "bucket") " VALUES (1,true),(2,false)"))
  (let [type     (get-in *accepted* [:identity :type])
        selected (placement-source :selected
                                   "selected"
                                   {:s/bucket "bucket"
                                    :s/movie
                                    {:column "movie"
                                     :reference
                                     {:type type
                                      :domain (get-in type
                                                      [:parameters
                                                       :identity-domain-id])}}})
        bucket   (placement-source :selected
                                   "bucket"
                                   {:b/id "id" :b/enabled "enabled"})
        orders   (source)
        q        '{:find [(min ?t)]
                   :in [$s $b $o]
                   :where [[$s ?r :s/bucket ?b] [$s ?r :s/movie ?movie]
                           [$b ?bucket :b/id ?b] [$b ?bucket :b/enabled ?on]
                           [(= ?on true)] [$o ?movie :order/title ?t]]
                   :query-source {:native-extrema
                                  {?t {:source $o :attribute :order/title}}}}
        query!   #(set (d/q % selected bucket orders))]
    (is (= [:costed-site-join]
           (mapv :policy
                 (:regions
                   (d/explain {:run? false} q selected bucket orders)))))
    (is (= #{["Alpha"]}
           (query! q)
           (query!
             (assoc-in q [:query-source :planning :estimate-max-requests] 0))))
    (is (empty? (query! (update q :where conj '[(= ?b 42)]))))
    (sql! (str "INSERT INTO " (table "bucket") " VALUES (7,true)"))
    (let [extra     (pg/source (accept-relation "bucket"
                                                {:c/id "id" :c/on "enabled"})
                               *profile*)
          filtered  (-> q
                        (update :in conj '$c)
                        (update :where
                                into
                                '[[$o ?movie :order/owner ?owner]
                                  [$c ?row :c/id ?owner] [$c ?row :c/on ?ok]
                                  [(= ?ok true)]])
                        (assoc-in [:query-source :planning]
                                  {:link-rtt-ns 1000 :estimate-budget-ms 1000}))
          placement (get-in (d/explain {:run? true}
                                       filtered
                                       selected
                                       bucket
                                       orders
                                       extra)
                            [:regions 0 :placement])]
      (is (= #{["Alpha"]} (set (d/q filtered selected bucket orders extra))))
      (is (= [:ordinary :filtered-receiver-transfer]
             ((juxt :mode :reason) placement)))
      (is (zero? (:live-sessions (pg/statistics extra)))))
    (sql! (str "UPDATE " (table "orders") " SET stamp='infinity' WHERE id=2"))
    (is (= :query-source/invalid
           (category
             #(query!
                (update q :where conj '[$o ?movie :order/stamp ?stamp])))))
    (is (every? #(zero? (:live-sessions (pg/statistics %)))
                [selected bucket orders]))))

(deftest fanout-timeout-restores-the-receiver-transaction
  (with-open [connection (DriverManager/getConnection (:jdbc-url *profile*))]
    (let
      [metrics (atom {:external-requests 0})
       context {:connection connection
                :cancelled (atom false)
                :profile (jdbc/profile! *profile*)
                :metrics metrics}
       setting
       #(jdbc/query!
          context
          :planning
          (str "SELECT current_setting('statement_timeout'), "
               "txid_current_snapshot()::text")
          []
          (fn [rs] [(.getString ^java.sql.ResultSet rs 1)
                    (.getString ^java.sql.ResultSet rs 2)]))]
      (jdbc/begin! context)
      (let [before   (setting)
            requests (:external-requests @metrics)]
        (is (nil? (jdbc/sample-fanout! context
                                       {:sql "SELECT 0,1,1 FROM pg_sleep(1)"
                                        :params []}
                                       50)))
        (is (= 3 (- (:external-requests @metrics) requests)))
        (is (= before (setting))))
      (.rollback connection))))

(deftest captures-pages-larger-than-the-default-row-maximum
  (sql! (str "CREATE VIEW "
             (table "wide_capture")
             " AS SELECT i::bigint AS id, i AS v"
             " FROM generate_series(1,3000) i"))
  (let [provider (pg/source (accept-relation "wide_capture"
                                             {:row/value "v"}
                                             {:key-columns ["id"]})
                            (assoc *profile* :fetch-size 4096))]
    (is (= 3000
           (count (d/q '[:find ?v :in $p :where [$p _ :row/value ?v]]
                       provider))))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest reused-statements-reset-timeouts-and-translate-preparation-errors
  (with-open [conn (DriverManager/getConnection (:jdbc-url *profile*))]
    (let [context  {:connection conn
                    :profile (jdbc/profile! (assoc *profile*
                                                   :statement-timeout-ms
                                                   5000))
                    :cancelled (atom false)}
          stmt     (.prepareStatement conn "SELECT 1")
          prepared (atom 0)
          prepare  #(do (swap! prepared inc) stmt)
          decode   #(.getInt ^java.sql.ResultSet % 1)]
      (try (.setQueryTimeout stmt 1000)
           (is (= [1] (jdbc/query-statement! context :fetch prepare decode 1)))
           ;; 5000 ms leaves the server one second to report its reason.
           (is (= 6 (.getQueryTimeout stmt)))
           (is (= 1 @prepared))
           (is (= :query-source/snapshot-lost
                  (category
                    #(jdbc/query-statement!
                       context
                       :fetch
                       (fn [] (throw (java.sql.SQLException. "closed" "08003")))
                       decode
                       1))))
           (finally (.close stmt))))))

(deftest fragment-key-rows-past-the-parameter-limit-fail-as-a-limit
  (let [provider   (source)
        ctl        (control/create {:limits {:binding-rows 8192
                                                 :binding-bytes
                                                 (* 64 1024 1024)}})
        request    (request provider ctl)
        descriptor (spi/-source-info provider)
        inputs     (mapv #(hash-map :variable (symbol (str "?k" %))
                                    :type :long
                                    :nullable? false)
                         (range 9))
        columns    [{:variable '?title :type :string :nullable? false}]
        planned    (spi/-plan-relational-fragment
                     provider
                     (merge request
                            {:mode :relational-fragment
                             :semantics-version 1
                             :sources [{:symbol '$p :descriptor descriptor}]
                             :bindings {}
                             :with []
                             :columns columns
                             :inputs inputs
                             :find [{:kind :variable :variable '?title}]
                             :clauses [{:id 0
                                        :kind :pattern
                                        :source-symbol '$p
                                        :terms '[[:var ?e] [:const :order/owner]
                                                 [:var ?k0]]}
                                       {:id 1
                                        :kind :pattern
                                        :source-symbol '$p
                                        :terms '[[:var ?e] [:const :order/title]
                                                 [:var ?title]]}]}))
        maximum    (get-in planned [:constraints :max-binding-rows])
        session    (spi/-open-session provider request)
        open       (fn [n]
                     (spi/-open-relational-fragment-cursor
                       session
                       (merge
                         (select-keys request
                                      [:control :query-id :spi-version
                                       :features :authorization :consistency
                                       :limits])
                         {:source-symbol '$p
                          :region-id 0
                          :scope-id (get-in descriptor [:scope :id])
                          :definition-fingerprint (:definition-fingerprint
                                                    descriptor)
                          :alternative-id "relational-fragment"
                          :plan (:plan planned)
                          :columns columns
                          :bindings (mapv (fn [i]
                                            {:binding-id i
                                             :values (into [7] (repeat 8 i))})
                                          (range n))})))]
    (is (< maximum 8192))
    (try (is (= :query-source/limit (category #(open (inc maximum)))))
         (let [cursor (open maximum)]
           (try (is (seq (:rows (consume cursor ctl {:columns columns} false))))
                (finally (spi/-close-cursor! cursor))))
         (finally (spi/-close-session! session)))
    (is (released? ctl))
    (control/close! ctl)))

(deftest bound-local-date-times-plan-across-native-joins
  ;; Plan metadata is EDN, so bound java.time values must not ride in :plan.
  (sql! (str "CREATE TABLE "
             (table "stamped")
             " (id bigint PRIMARY KEY, ts timestamp NOT NULL, city text,"
             " state text)"))
  (sql! (str "INSERT INTO "
             (table "stamped")
             " SELECT i, timestamp '2019-01-01' + (i % 365) * interval '1 day',"
             " 'city' || (i % 50), 'S' || (i % 5)"
             " FROM generate_series(1,2000) i"))
  (let [path     (u/tmp-dir (str "federation-postgres-stamped-" (random-uuid)))
        conn     (d/get-conn path
                             {:spelling/city {:db/valueType :db.type/string}
                              :spelling/state {:db/valueType :db.type/string}
                              :spelling/place {:db/valueType :db.type/string}}
                             {:background-sampling? false})
        provider (pg/source (accept-relation "stamped"
                                             {:txn/time "ts"
                                              :txn/city "city"
                                              :txn/state "state"})
                            *profile*)
        lo       (LocalDateTime/parse "2019-07-01T00:00")
        hi       (LocalDateTime/parse "2020-01-01T00:00")
        day      #(LocalDateTime/parse "2019-01-01T00:00")
        expected (frequencies
                   (for [i     (range 1 2001)
                         :let  [ts (.plusDays ^LocalDateTime (day) (mod i 365))]
                         :when (and (not (.isBefore ts lo))
                                    (.isBefore ts hi))]
                     (str "place" (mod (mod i 50) 10))))]
    (try
      (d/transact! conn
                   (vec (for [i (range 50)]
                          {:spelling/city (str "city" i)
                           :spelling/state (str "S" (mod i 5))
                           :spelling/place (str "place" (mod i 10))})))
      (is (= expected
             (into {}
                   (d/q '[:find ?p (count ?t)
                          :in $ $txn ?lo ?hi
                          :where [$txn ?t :txn/time ?ts] [(>= ?ts ?lo)]
                          [(< ?ts ?hi)] [$txn ?t :txn/city ?city]
                          [$txn ?t :txn/state ?st] [?s :spelling/city ?city]
                          [?s :spelling/state ?st] [?s :spelling/place ?p]]
                        (d/db conn)
                        provider
                        lo
                        hi))))
      (is (zero? (:live-sessions (pg/statistics provider))))
      (finally (d/close conn) (u/delete-files path)))))

(deftest shared-numeric-aggregate-vectors
  (let [n (atom 0)]
    (numeric/check!
      (fn [kind inputs]
        (let [name (str "num_" (swap! n inc))]
          (sql! (str "CREATE TABLE " (table name) " (id bigint PRIMARY KEY, x "
                     ({:double "float8" :float "float4" :long "bigint"} kind)
                     ")"))
          (numeric/insert! *db* (table name) inputs)
          (pg/source (accept-relation name
                                      {:num/x "x"}
                                      {:relation-id (keyword "test" name)
                                       :identity-attribute :num/id})
                     *profile*))))))

(deftest negated-source-facts-join-native-prefixes-as-column-absences
  ;; A zip-less transaction matches only zip-less native spellings. Both
  ;; negations stay in one fragment: the source's as a column absence, the
  ;; native one in the native prefix.
  (sql! (str "CREATE TABLE "
             (table "txn")
             " (id bigint PRIMARY KEY, city text, state text, zip text)"))
  (sql! (str "INSERT INTO "
             (table "txn")
             " SELECT i, 'city' || (i % 20), 'S' || (i % 4),"
             " CASE WHEN i % 5 = 0 THEN NULL ELSE lpad((i % 20)::text, 5, '0')"
             " END FROM generate_series(1,400) i"))
  (let [path     (u/tmp-dir (str "federation-postgres-zipless-" (random-uuid)))
        conn     (d/get-conn path
                             {:spelling/city {:db/valueType :db.type/string}
                              :spelling/state {:db/valueType :db.type/string}
                              :spelling/zip {:db/valueType :db.type/string}
                              :spelling/place {:db/valueType :db.type/string}}
                             {:background-sampling? false})
        provider (pg/source (accept-relation "txn"
                                             {:txn/city "city"
                                              :txn/state "state"
                                              :txn/zip "zip"})
                            *profile*)
        q        '[:find ?p (count ?t)
                   :in $ $txn
                   :where [$txn ?t :txn/city ?c] [$txn ?t :txn/state ?st]
                   (not [$txn ?t :txn/zip _]) [?s :spelling/city ?c]
                   [?s :spelling/state ?st] (not [?s :spelling/zip _])
                   [?s :spelling/place ?p]]
        ;; Spelling i covers city i and state i % 4; even ones carry a zip.
        expected (frequencies
                   (for [i     (range 1 401)
                         :when (zero? (mod i 5))
                         :let  [c (mod i 20)]
                         :when (odd? c)]
                     (str "place" (mod c 3))))]
    (try
      (d/transact! conn
                   (vec (for [i (range 20)]
                          (cond-> {:spelling/city (str "city" i)
                                   :spelling/state (str "S" (mod i 4))
                                   :spelling/place (str "place" (mod i 3))}
                            (even? i) (assoc :spelling/zip
                                             (format "%05d" i))))))
      (is (seq expected))
      (is (= expected (into {} (d/q q (d/db conn) provider))))
      (let [explained (d/explain {:run? true} q (d/db conn) provider)]
        (is (fragment-plan? explained))
        (is (= 1 (count (:cursors explained)))))
      (is (zero? (:live-sessions (pg/statistics provider))))
      (finally (d/close conn) (u/delete-files path)))))

(defn- query-map
  "The map form of a vector query."
  [q]
  (into {}
        (map (fn [[[k] v]] [k (vec v)]))
        (partition 2 (partition-by keyword? q))))

(deftest disjoint-rule-bodies-run-as-one-fragment-each
  ;; A transaction with a zip is placed by its zip, one without by city and
  ;; state. The bodies are disjoint on ?t, so the rule's counts are the sums
  ;; of the per-body fragments' counts, on one session.
  (sql! (str "CREATE TABLE "
             (table "txn")
             " (id bigint PRIMARY KEY, ts timestamp, city text, state text,"
             " zip text)"))
  (sql! (str "INSERT INTO "
             (table "txn")
             " SELECT i, timestamp '2024-01-01' + (i % 40) * interval '1 day',"
             " 'city' || (i % 20), 'S' || (i % 4),"
             " CASE WHEN i % 5 = 0 THEN NULL ELSE lpad((i % 20)::text, 5, '0')"
             " END FROM generate_series(1,400) i"))
  (let [path     (u/tmp-dir (str "federation-postgres-bodies-" (random-uuid)))
        conn     (d/get-conn path
                             {:spelling/city {:db/valueType :db.type/string}
                              :spelling/state {:db/valueType :db.type/string}
                              :spelling/zip {:db/valueType :db.type/string}
                              :spelling/place {:db/valueType :db.type/string}}
                             {:background-sampling? false})
        provider (pg/source (accept-relation "txn"
                                             {:txn/time "ts"
                                              :txn/city "city"
                                              :txn/state "state"
                                              :txn/zip "zip"})
                            *profile*)
        rules    '[[(txn-place ?t ?p)
                    [$txn ?t :txn/city ?c] [$txn ?t :txn/state ?st]
                    [$txn ?t :txn/zip ?z] [?s :spelling/city ?c]
                    [?s :spelling/state ?st] [?s :spelling/zip ?z]
                    [?s :spelling/place ?p]]
                   [(txn-place ?t ?p)
                    [$txn ?t :txn/city ?c] [$txn ?t :txn/state ?st]
                    (not [$txn ?t :txn/zip _]) [?s :spelling/city ?c]
                    [?s :spelling/state ?st] (not [?s :spelling/zip _])
                    [?s :spelling/place ?p]]]
        ;; The second body overlaps the first, so it proves no disjointness.
        overlap  '[[(txn-place ?t ?p)
                    [$txn ?t :txn/city ?c] [$txn ?t :txn/zip ?z]
                    [?s :spelling/city ?c] [?s :spelling/zip ?z]
                    [?s :spelling/place ?p]]
                   [(txn-place ?t ?p)
                    [$txn ?t :txn/city ?c] [?s :spelling/city ?c]
                    [?s :spelling/place ?p]]]
        counts   '[:find ?p (count ?t)
                   :in $ $txn % ?lo ?hi
                   :where [$txn ?t :txn/time ?ts] [(>= ?ts ?lo)] [(< ?ts ?hi)]
                   (txn-place ?t ?p)]
        plain    '[:find ?p ?t
                   :in $ $txn % ?lo ?hi
                   :where [$txn ?t :txn/time ?ts] [(>= ?ts ?lo)] [(< ?ts ?hi)]
                   (txn-place ?t ?p)]
        lo       (LocalDateTime/parse "2024-01-01T00:00")
        hi       (LocalDateTime/parse "2024-01-31T00:00")
        window   (filter #(< (mod % 40) 30) (range 1 401))
        ;; Spelling c covers city c and state c % 4; even ones carry a zip.
        placed   (set (for [i     window
                            :let  [c (mod i 20)]
                            :when (if (zero? (mod i 5)) (odd? c) (even? c))]
                        [(str "place" (mod c 3)) i]))
        tally    #(into {} (map (fn [[p n]] [p n]))
                        (frequencies (map first %)))]
    (try
      (d/transact! conn
                   (vec (for [i (range 20)]
                          (cond-> {:spelling/city (str "city" i)
                                   :spelling/state (str "S" (mod i 4))
                                   :spelling/place (str "place" (mod i 3))}
                            (even? i) (assoc :spelling/zip
                                             (format "%05d" i))))))
      (is (seq placed))
      (let [args [(d/db conn) provider rules lo hi]]
        (is (= (tally placed) (into {} (apply d/q counts args))))
        ;; ?t is an entity reference; each placed row appears once.
        (is (= (tally placed) (tally (apply d/q plain args))))
        (doseq [q [counts plain]]
          (let [explained (apply d/explain {:run? true} q args)]
            (is (= 2 (count (filter #(= :relational-fragment-v1 (:policy %))
                                    (:regions explained)))))
            (is (= 2 (count (:cursors explained))))
            (is (every? #(= "relational-fragment" (:alternative-id %))
                        (:cursors explained)))))
        ;; Only the merged result counts against :result-rows, not the
        ;; branch results that feed it.
        (doseq [[q n] [[counts 3] [plain (count placed)]]]
          (is (= n (count (apply d/q
                                 (assoc (query-map q)
                                        :query-source
                                        {:limits {:result-rows n}})
                                 args))))))
      (is (= (tally (set (for [i window]
                           [(str "place" (mod (mod i 20) 3)) i])))
             (into {} (d/q counts (d/db conn) provider overlap lo hi))))
      (is (zero? (:live-sessions (pg/statistics provider))))
      (finally (d/close conn) (u/delete-files path)))))

(deftest presence-bodies-read-the-relation-once
  ;; The bodies differ only in whether a transaction has a zip. One grouped
  ;; statement reads both, the zip or NULL, and each body's rest of the
  ;; query joins its share of the groups. Users 0 to 5 have a CRM record.
  ;; After the whole query runs out of memory, the rest of the query first
  ;; finds the keys it can join, and the statement returns only those.
  (sql! (str "CREATE TABLE "
             (table "txn")
             " (id bigint PRIMARY KEY, ts timestamp, city text, state text,"
             " zip text, usr bigint)"))
  (sql! (str "INSERT INTO "
             (table "txn")
             " SELECT i, timestamp '2024-01-01' + (i % 40) * interval '1 day',"
             " 'city' || (i % 20), 'S' || (i % 4),"
             " CASE WHEN i % 5 = 0 THEN NULL ELSE lpad((i % 20)::text, 5, '0')"
             " END, i % 7 FROM generate_series(1,20000) i"))
  (sql! (str "ANALYZE " (table "txn")))
  (sql! (str "CREATE TABLE " (table "crm")
             " (id bigint PRIMARY KEY, pos bigint NOT NULL,"
             " region text NOT NULL)"))
  (sql! (str "INSERT INTO " (table "crm")
             " SELECT u, u, 'R' || (u % 2) FROM generate_series(0,5) u"))
  (let [path     (u/tmp-dir (str "federation-postgres-fused-" (random-uuid)))
        conn     (d/get-conn path
                             {:spelling/city {:db/valueType :db.type/string}
                              :spelling/state {:db/valueType :db.type/string}
                              :spelling/zip {:db/valueType :db.type/string}
                              :spelling/place {:db/valueType :db.type/string}}
                             {:background-sampling? false})
        provider (pg/source (accept-relation "txn"
                                             {:txn/time "ts"
                                              :txn/city "city"
                                              :txn/state "state"
                                              :txn/zip "zip"
                                              :txn/user "usr"})
                            *profile*)
        crm      (pg/source (accept-relation "crm"
                                             {:crm/position "pos"
                                              :crm/region "region"}
                                             {:relation-id :test/crm
                                              :identity-attribute :crm/id})
                            (assoc *profile* :compute-context-id :test/crm))
        rules    '[[(txn-place ?t ?p)
                    [$txn ?t :txn/city ?c] [$txn ?t :txn/state ?st]
                    [$txn ?t :txn/zip ?z] [?s :spelling/city ?c]
                    [?s :spelling/state ?st] [?s :spelling/zip ?z]
                    [?s :spelling/place ?p]]
                   [(txn-place ?t ?p)
                    [$txn ?t :txn/city ?c] [$txn ?t :txn/state ?st]
                    (not [$txn ?t :txn/zip _]) [?s :spelling/city ?c]
                    [?s :spelling/state ?st] (not [?s :spelling/zip _])
                    [?s :spelling/place ?p]]]
        q        '[:find ?p ?region (count ?t)
                   :in $ $txn $crm % ?lo ?hi
                   :where [$txn ?t :txn/time ?ts] [(>= ?ts ?lo)] [(< ?ts ?hi)]
                   [$txn ?t :txn/user ?u] [$crm ?c :crm/position ?u]
                   [$crm ?c :crm/region ?region]
                   (txn-place ?t ?p)]
        lo       (LocalDateTime/parse "2024-01-01T00:00")
        hi       (LocalDateTime/parse "2024-01-31T00:00")
        ;; Spelling c covers city c and state c % 4; even ones carry a zip.
        expected (frequencies
                   (for [i     (range 1 20001)
                         :when (< (mod i 40) 30)
                         :let  [c (mod i 20)
                                u (mod i 7)]
                         :when (if (zero? (mod i 5)) (odd? c) (even? c))
                         :when (< u 6)]
                     [(str "place" (mod c 3)) (str "R" (mod u 2))]))]
    (try
      (d/transact! conn
                   (vec (for [i (range 20)]
                          (cond-> {:spelling/city (str "city" i)
                                   :spelling/state (str "S" (mod i 4))
                                   :spelling/place (str "place" (mod i 3))}
                            (even? i) (assoc :spelling/zip
                                             (format "%05d" i))))))
      (let [args   [(d/db conn) provider crm rules lo hi]
            rows   (set (map (fn [[k n]] (conj k n)) expected))
            ;; Too small for the whole join's rows, so the bodies split.
            small  (assoc (query-map q)
                          :query-source
                          {:limits {:retained-bytes (* 16 1024 1024)}})
            whole  (assoc-in small [:query-source :planning :pre-aggregate?]
                             false)
            plan   (apply d/explain {:run? true} small args)]
        (is (seq expected))
        (is (= rows (set (apply d/q q args))))
        (is (= rows (set (apply d/q small args))))
        (is (= :query-source/limit (category #(apply d/q whole args))))
        ;; The rest joins 10 spellings with a zip and 10 without, each with
        ;; the 6 CRM users: the statement keeps only their (city, state,
        ;; user) groups.
        (is (= [{:present 0 :absent 1 :at 2 :key-values 120}]
               (get-in plan [:pre-aggregate :fused]))))
      (is (zero? (:live-sessions (pg/statistics provider))))
      (finally (d/close conn) (u/delete-files path)))))

(deftest unions-mix-fragments-with-whole-relational-branches
  ;; The first body joins native spellings and runs as a fragment. The second
  ;; reads the transactions only, so it has no native join key and runs as
  ;; one relational query, on the same session.
  (sql! (str "CREATE TABLE "
             (table "txn")
             " (id bigint PRIMARY KEY, n bigint, city text, state text)"))
  (sql! (str "INSERT INTO "
             (table "txn")
             " SELECT i, i, 'city' || (i % 20),"
             " CASE WHEN i % 5 = 0 THEN NULL ELSE 'S' || (i % 4) END"
             " FROM generate_series(1,400) i"))
  (let [path     (u/tmp-dir (str "federation-postgres-mixed-" (random-uuid)))
        conn     (d/get-conn path
                             {:spelling/city {:db/valueType :db.type/string}
                              :spelling/place {:db/valueType :db.type/string}}
                             {:background-sampling? false})
        provider (pg/source (accept-relation "txn"
                                             {:txn/n "n"
                                              :txn/city "city"
                                              :txn/state "state"})
                            *profile*)
        ;; No place for the spelling, or no state at all.
        rules    '[[(unplaced ?t)
                    [$txn ?t :txn/city ?c] [?s :spelling/city ?c]
                    (not [?s :spelling/place _])]
                   [(unplaced ?t)
                    [$txn ?t :txn/city _] (not [$txn ?t :txn/state _])]]
        q        '{:find  [?n ?c]
                   :in    [$ $txn % ?lo]
                   :where [[$txn ?t :txn/n ?n] [(>= ?n ?lo)]
                           [$txn ?t :txn/city ?c] (unplaced ?t)]}
        ;; Cities 0 to 9 have no place; a multiple of 5 has no state. Both
        ;; hold for some rows.
        expected (set (for [i     (range 101 401)
                            :when (or (< (mod i 20) 10) (zero? (mod i 5)))]
                        [i (str "city" (mod i 20))]))
        n        (count expected)]
    (try
      (d/transact! conn
                   (vec (for [i (range 20)]
                          (cond-> {:spelling/city (str "city" i)}
                            (<= 10 i) (assoc :spelling/place
                                             (str "place" i))))))
      (let [args [(d/db conn) provider rules 101]]
        (is (= expected (set (apply d/q q args))))
        (doseq [run? [false true]]
          (is (= [:relational-fragment-v1 :relational-v1]
                 (filterv #{:relational-fragment-v1 :relational-v1}
                          (map :policy
                               (:regions (apply d/explain {:run? run?} q
                                                args)))))))
        (is (= ["relational-fragment" "relational"]
               (mapv :alternative-id
                     (:cursors (apply d/explain {:run? true} q args)))))
        ;; A row both bodies return is one result.
        (is (= n (count (apply d/q
                               (assoc q :query-source
                                      {:limits {:result-rows n}})
                               args))))
        (is (= :query-source/limit
               (category #(apply d/q
                                 (assoc q :query-source
                                        {:limits {:result-rows (dec n)}})
                                 args))))
        ;; Shapes that process the merged rows again.
        (is (= (set (map second expected))
               (set (apply d/q (assoc q :find '[[?c ...]]) args))))
        (is (= (take 5 (sort expected))
               (apply d/q (assoc q :order-by '[?n :asc] :limit 5) args)))
        ;; Counts need disjoint fragments, so overlapping bodies keep the core.
        (is (= (frequencies (map second expected))
               (into {} (apply d/q (assoc q :find '[?c (count ?n)]) args)))))
      (is (zero? (:live-sessions (pg/statistics provider))))
      (finally (d/close conn) (u/delete-files path)))))

(deftest negations-read-native-keys-before-their-provider-lookups
  ;; Cards without a transaction, through native user codes. Inside the
  ;; negation, each card's user is resolved natively before transactions
  ;; are read by user, rather than read by card index once per card, or
  ;; native codes joined to every card. A second negation keeps the query
  ;; from running as an anti-join in PostgreSQL.
  (sql! (str "CREATE TABLE " (table "cards")
             " (id bigint PRIMARY KEY, raw text, idx bigint)"))
  (sql! (str "INSERT INTO " (table "cards")
             " SELECT i, 'r' || (i % 20), i % 3 FROM generate_series(1,60) i"))
  (sql! (str "CREATE TABLE " (table "txn")
             " (id bigint PRIMARY KEY, uid bigint, idx bigint)"))
  (sql! (str "INSERT INTO " (table "txn")
             " SELECT i, i % 10, i % 2 FROM generate_series(1,300) i"))
  (let [path     (u/tmp-dir (str "federation-postgres-unused-" (random-uuid)))
        conn     (d/get-conn path
                             {:code/long {:db/valueType :db.type/long}
                              :code/raw {:db/valueType :db.type/string}}
                             {:background-sampling? false})
        cards    (pg/source (accept-relation "cards"
                                             {:card/raw "raw"
                                              :card/idx "idx"}
                                             {:relation-id :test/cards})
                            *profile*)
        txns     (pg/source (accept-relation "txn"
                                             {:txn/uid "uid"
                                              :txn/idx "idx"}
                                             {:relation-id :test/txn})
                            *profile*)
        q        '[:find ?raw ?i
                   :in $ $cards $txn
                   :where [$cards ?k :card/raw ?raw] [$cards ?k :card/idx ?i]
                   (not [$txn ?t :txn/uid ?pos] [$txn ?t :txn/idx ?i2]
                        [?u :code/long ?pos] [?u :code/raw ?raw2]
                        [$cards ?k :card/raw ?raw2]
                        [$cards ?k :card/idx ?i2])
                   (not [$cards ?k :card/raw "none"])]
        ;; User u is code r(u); transactions use users 0-9 and indexes 0-1.
        used     (set (for [i (range 1 301)] [(str "r" (mod i 10)) (mod i 2)]))
        expected (set (remove used (for [i (range 1 61)]
                                     [(str "r" (mod i 20)) (mod i 3)])))]
    (try
      (d/transact! conn (vec (for [i (range 20)]
                               {:code/long i :code/raw (str "r" i)})))
      (is (seq expected))
      (is (= expected (set (d/q q (d/db conn) cards txns))))
      (let [steps (mapcat :steps
                          (:regions (d/explain {:run? true} q (d/db conn)
                                               cards txns)))]
        (is (= [['?pos]]
               (map :requires (filter #(= '$txn (:source %)) steps)))))
      (is (zero? (:live-sessions (pg/statistics cards))))
      (finally (d/close conn) (u/delete-files path)))))

(deftest negations-filtered-by-scalar-inputs
  ;; Cards without a transaction in a window. The negation shares the card
  ;; and the window bounds with its parent; the bounds are single-valued
  ;; inputs that only its predicates use.
  (sql! (str "CREATE TABLE " (table "cards")
             " (id bigint PRIMARY KEY, raw text, idx bigint)"))
  (sql! (str "INSERT INTO " (table "cards")
             " SELECT i, 'r' || (i % 20), i % 3 FROM generate_series(1,60) i"))
  (sql! (str "CREATE TABLE " (table "txn")
             " (id bigint PRIMARY KEY, uid bigint, idx bigint, ts bigint)"))
  (sql! (str "INSERT INTO " (table "txn")
             " SELECT i, i % 10, i % 2, i FROM generate_series(1,300) i"))
  (let [path  (u/tmp-dir (str "federation-postgres-window-" (random-uuid)))
        conn  (d/get-conn path
                          {:code/long {:db/valueType :db.type/long}
                           :code/raw {:db/valueType :db.type/string}}
                          {:background-sampling? false})
        cards (pg/source (accept-relation "cards"
                                          {:card/raw "raw"
                                           :card/idx "idx"}
                                          {:relation-id :test/cards})
                         *profile*)
        txns  (pg/source (accept-relation "txn"
                                          {:txn/uid "uid"
                                           :txn/idx "idx"
                                           :txn/ts "ts"}
                                          {:relation-id :test/txn})
                         *profile*)
        body  '[[$txn ?t :txn/uid ?pos] [$txn ?t :txn/idx ?i2]
                [$txn ?t :txn/ts ?ts] [(>= ?ts ?lo)] [(< ?ts ?hi)]
                [?u :code/long ?pos] [?u :code/raw ?raw2]
                [$cards ?k :card/raw ?raw2]
                [$cards ?k :card/idx ?i2]]
        q     {:find  '[?raw ?i]
               :in    '[$ $cards $txn ?lo ?hi]
               :where (into '[[$cards ?k :card/raw ?raw]
                              [$cards ?k :card/idx ?i]]
                            [(apply list 'not body)])}
        ;; Transaction i has user i mod 10, index i mod 2 and time i.
        expected
        (fn [lo hi]
          (let [used (set (for [i (range lo hi) :when (<= 1 i 300)]
                            [(str "r" (mod i 10)) (mod i 2)]))]
            (set (remove used (for [i (range 1 61)]
                                [(str "r" (mod i 20)) (mod i 3)])))))]
    (try
      (d/transact! conn (vec (for [i (range 20)]
                               {:code/long i :code/raw (str "r" i)})))
      (doseq [[lo hi] [[1 301] [10 14] [50 50] [0 1] [295 400]]]
        (is (= (expected lo hi)
               (set (d/q q (d/db conn) cards txns lo hi)))
            (pr-str [lo hi])))
      (let [args [(d/db conn) cards txns 10 14]
            n    (count (expected 10 14))]
        ;; The body runs once in PostgreSQL, natives as its prefix; the
        ;; rest is one relational query; both on the same sessions.
        (doseq [run? [false true]]
          (is (= [:relational-fragment-v1 :relational-v1]
                 (filterv #{:relational-fragment-v1 :relational-v1}
                          (map :policy
                               (:regions (apply d/explain {:run? run?} q
                                                args)))))))
        ;; Rows repeat across cards before projection; each result counts
        ;; once.
        (is (= n (count (apply d/q (assoc q :query-source
                                          {:limits {:result-rows n}})
                               args))))
        (is (= :query-source/limit
               (category #(apply d/q
                                 (assoc q :query-source
                                        {:limits {:result-rows (dec n)}})
                                 args))))
        ;; not-join names its join variables.
        (is (= (expected 10 14)
               (set (apply d/q
                           (assoc q :where
                                  (into (pop (:where q))
                                        [(apply list 'not-join
                                                '[?k ?lo ?hi] body)]))
                           args))))
        ;; A second negation keeps the ordinary plan, with the same rows.
        (is (= (set (remove #(= "r3" (first %)) (expected 10 14)))
               (set (apply d/q
                           (update q :where conj
                                   '(not [$cards ?k :card/raw "r3"]))
                           args)))))
      (is (zero? (:live-sessions (pg/statistics cards))))
      (finally (d/close conn) (u/delete-files path)))))

(deftest fragment-rows-stream-when-they-name-their-native-group
  ;; Each spelling is one native group, keyed by city and state. A row's ?t
  ;; fixes both through cardinality-one columns, so [?t ?p] rows are distinct
  ;; across statements and stream; [?n ?p] rows cannot show their group.
  (sql! (str "CREATE TABLE "
             (table "txn")
             " (id bigint PRIMARY KEY, n bigint, city text, state text)"))
  (sql! (str "INSERT INTO "
             (table "txn")
             " SELECT i, i, 'city' || (i % 20), 'S' || (i % 4)"
             " FROM generate_series(1,20000) i"))
  (let [path     (u/tmp-dir (str "federation-postgres-stream-" (random-uuid)))
        conn     (d/get-conn path
                             {:spelling/city {:db/valueType :db.type/string}
                              :spelling/state {:db/valueType :db.type/string}
                              :spelling/place {:db/valueType :db.type/string}}
                             {:background-sampling? false})
        provider (pg/source (accept-relation "txn"
                                             {:txn/n "n"
                                              :txn/city "city"
                                              :txn/state "state"})
                            (assoc *profile* :fetch-size 4096))
        small    {:limits {:result-rows 1000}}
        query    {:find         '[?t ?p]
                  :in           '[$ $txn]
                  :query-source small
                  :where        '[[$txn ?t :txn/city ?c]
                                  [$txn ?t :txn/state ?st]
                                  [?s :spelling/city ?c]
                                  [?s :spelling/state ?st]
                                  [?s :spelling/place ?p]]}
        counted  (assoc query :find '[?p (count ?t)])
        numbered (assoc query :find '[?n ?p]
                        :where (conj (:where query) '[$txn ?t :txn/n ?n]))
        count+   (fn [n _] (inc n))]
    (try
      (d/transact! conn
                   (vec (for [i (range 20)]
                          {:spelling/city (str "city" i)
                           :spelling/state (str "S" (mod i 4))
                           :spelling/place (str "place" (mod i 3))})))
      (let [db (d/db conn)]
        (is (fragment-plan? (d/explain {:run? false} query db provider)))
        (is (thrown? Exception (d/q query db provider)))
        (is (= 20000 (reduce count+ 0 (d/q-reducible query db provider))))
        (is (= {"place0" 7000 "place1" 7000 "place2" 6000}
               (into {} (d/q counted db provider))
               (into {} (d/q-reducible counted db provider))))
        ;; A reduced value stops fetching and closes the cursor.
        (is (= :stop
               (reduce (fn [n _] (if (= 99 n) (reduced :stop) (inc n)))
                       0
                       (d/q-reducible query db provider))))
        (is (= "rf failed"
               (try (reduce (fn [_ _] (throw (ex-info "rf failed" {})))
                            0
                            (d/q-reducible query db provider))
                    (catch Exception e (ex-message e)))))
        ;; Without ?t a row cannot show its group, so the result is retained.
        (is (thrown? Exception
                     (reduce count+ 0 (d/q-reducible numbered db provider)))))
      (is (zero? (:live-sessions (pg/statistics provider))))
      (finally (d/close conn) (u/delete-files path)))))

(deftest temporal-cutoffs-are-typed-once-not-cast-per-row
  ;; A cutoff bound as varchar reaches the filter as a cast PostgreSQL runs
  ;; on every row. Bound untyped, the cast types the parameter once.
  (sql! (str "CREATE TABLE "
             (table "stamps")
             " (id bigint PRIMARY KEY, ts timestamp, d date,"
             " at timestamptz)"))
  (sql! (str "INSERT INTO "
             (table "stamps")
             " SELECT i, timestamp '2024-01-01' + i * interval '1 hour',"
             " date '2024-01-01' + i,"
             " timestamptz '2024-01-01 00:00:00+00' + i * interval '1 hour'"
             " FROM generate_series(1,100) i"))
  (let [context {:connection *db* :profile {:statement-timeout-ms 60000}}
        run     (fn [sql params]
                  (with-open [stmt (jdbc/statement context sql params)
                              rs   (.executeQuery stmt)]
                    (loop [out []]
                      (if (.next rs)
                        (recur (conj out (.getString rs 1)))
                        out))))]
    (doseq [[column type x expected]
            [["ts" "timestamp" (LocalDateTime/parse "2024-01-02T12:00") 65]
             ["d" "date" (java.time.LocalDate/parse "2024-02-01") 70]
             ["at" "timestamptz" (Instant/parse "2024-01-02T12:00:00Z") 65]]]
      (let [[filter params] (plan/comparison-filter type column :>= x)
            from            (str " FROM " (table "stamps") " WHERE " filter)
            plan            (apply str (run (str "EXPLAIN SELECT 1" from)
                                            params))]
        (is (= [(str expected)] (run (str "SELECT count(*)" from) params)))
        (is (not (.contains plan "cstring")))
        ;; The varchar binding this replaces casts on every row.
        (is (.contains (apply str (run (str "EXPLAIN SELECT 1" from)
                                       (map second params)))
                       "cstring"))))))

(deftest cross-temporal-joins-fall-back-to-core-equality
  ;; date and timestamptz share the :data logical type, but their Java
  ;; representations are distinct in core. SQL would coerce a date to
  ;; midnight timestamptz, so mixed comparisons must not delegate.
  (sql! (str "CREATE TABLE "
             (table "temporal_mix")
             " (id bigint PRIMARY KEY, d date, at timestamptz,"
             " d2 date, at2 timestamptz)"))
  (sql! (str "INSERT INTO "
             (table "temporal_mix")
             " VALUES (1, date '2024-01-01',"
             " timestamptz '2024-01-01 00:00:00+00',"
             " date '2024-01-01',"
             " timestamptz '2024-01-01 00:00:00+00')"))
  (let [accepted (pg/accept-mapping
                   (pg/discover *profile* [*schema* "temporal_mix"])
                   {:source-instance-id unit/source-id
                    :relation-id :test/temporal-mix
                    :identity-attribute :o/id
                    :attributes {:o/day "d" :o/day2 "d2"
                                 :o/stamp "at" :o/stamp2 "at2"}})
        auto     (pg/source accepted *profile*)
        core     (pg/source accepted
                             (assoc *profile* :relational? false))
        both     (fn [q] [(set (d/q q core)) (set (d/q q auto))])]
    (doseq [q ['{:find [?x] :in [$p]
                 :where [[$p ?e :o/day ?x] [$p ?e :o/stamp ?x]]}
               '{:find [?e] :in [$p]
                 :where [[$p ?e :o/day ?d] [$p ?e :o/stamp ?t]
                         [(= ?d ?t)]]}]]
      (is (= [#{} #{}] (both q))))
    (doseq [operator '[= not= < <= > >=]
            :let [q {:find '[?e] :in '[$p]
                     :where [['$p '?e :o/day '?d]
                             ['$p '?e :o/stamp '?t]
                             [(list operator '?d '?t)]]}]]
      (let [[expected actual] (both q)]
        (is (= expected actual))))
    (doseq [q ['{:find [?x] :in [$p]
                 :where [[$p ?e :o/day ?x] [$p ?e :o/day2 ?x]]}
               '{:find [?e] :in [$p]
                 :where [[$p ?e :o/stamp ?t] [$p ?e :o/stamp2 ?u]
                         [(= ?t ?u)]]}]]
      (let [[expected actual] (both q)]
        (is (= expected actual))
        (is (seq expected))))))

(deftest portal-pages-do-not-spend-external-requests
  ;; 5,000 rows are about 40 pages of 128. Only the requests that start work
  ;; (setup, DECLARE) count against :external-requests; the pages wait for
  ;; concurrency like any request but are continuations.
  (sql! (str "CREATE TABLE " (table "pages")
             " (id bigint PRIMARY KEY, v text)"))
  (sql! (str "INSERT INTO " (table "pages")
             " SELECT i, 'v' || i FROM generate_series(1, 5000) i"))
  (let [provider (pg/source (accept-relation "pages" {:page/v "v"})
                            *profile*)
        q        {:find '[?e ?v]
                  :in '[$p]
                  :where '[[$p ?e :page/v ?v]]
                  :query-source {:limits {:external-requests 16}}}]
    (is (= 5000 (count (d/q q provider))))
    (is (= :query-source/limit
           (category #(d/q (assoc-in q [:query-source :limits
                                        :external-requests]
                                     1)
                           provider))))))

(deftest negations-built-as-seqs-plan-like-lists
  ;; Clauses built in code are often seqs (list*, cons, concat), not lists.
  ;; The native parser accepts them, so federated queries do too.
  (sql! (str "CREATE TABLE " (table "notes")
             " (id bigint PRIMARY KEY, v text, note text)"))
  (sql! (str "INSERT INTO " (table "notes") " VALUES"
             " (1, 'a', NULL), (2, 'b', 'x'), (3, 'c', NULL)"))
  (let [provider (pg/source (accept-relation "notes"
                                             {:note/v "v" :note/note "note"})
                            *profile*)
        absent   '[[$p ?e :note/note _]]
        listed   '{:find [?v] :in [$p]
                   :where [[$p ?e :note/v ?v] (not [$p ?e :note/note _])]}]
    (is (= #{["a"] ["c"]} (d/q listed provider)))
    (doseq [clause [(list* 'not absent)
                    (cons 'not absent)
                    (concat '(not) absent)]]
      (is (= #{["a"] ["c"]}
             (d/q (assoc listed :where ['[$p ?e :note/v ?v] clause])
                  provider))
          (pr-str (class clause))))))

(deftest grouped-joins-aggregate-the-source-part-first
  ;; Spend per customer state, with customers in another compute context.
  ;; Under a small memory limit the joined rows do not fit, so the query
  ;; reruns split: PostgreSQL sums per user, and the outer query combines
  ;; the sums over the customers. The answer equals the unsplit query's
  ;; under the default limits, including duplicate customers and unmatched
  ;; users.
  (sql! (str "CREATE TABLE " (table "spend")
             " (id bigint PRIMARY KEY, usr bigint NOT NULL,"
             " amount numeric(10,2) NOT NULL, ts bigint NOT NULL)"
             ;; Statistics appear only through the ANALYZE below.
             " WITH (autovacuum_enabled = false)"))
  (sql! (str "INSERT INTO " (table "spend")
             " SELECT i, i % 7, (i % 13) * 1.25, i"
             " FROM generate_series(1, 50000) i"))
  ;; Users 1 and 2 have two customers each, in one and in two states;
  ;; user 6 has none and user 9 has no spend.
  (sql! (str "CREATE TABLE " (table "customers")
             " (id bigint PRIMARY KEY, pos bigint NOT NULL,"
             " state text NOT NULL)"))
  (sql! (str "INSERT INTO " (table "customers") " VALUES"
             " (1, 1, 'CA'), (2, 1, 'CA'), (3, 2, 'CA'), (4, 2, 'NY'),"
             " (5, 3, 'NY'), (6, 4, 'WA'), (7, 5, 'WA'), (8, 0, 'OR'),"
             " (9, 9, 'OR')"))
  (let [provider  (pg/source (accept-relation "spend"
                                              {:spend/user "usr"
                                               :spend/amount "amount"
                                               :spend/ts "ts"})
                             *profile*)
        customers (pg/source (accept-relation "customers"
                                              {:cust/pos "pos"
                                               :cust/state "state"}
                                              {:relation-id :test/customers
                                               :identity-attribute :cust/id})
                             (assoc *profile*
                                    :compute-context-id :test/customers))
        sum-q     '{:find [?st (sum ?amt)]
                    :with [?t]
                    :in [$k $s ?lo ?hi]
                    :where [[$s ?t :spend/ts ?ts] [(>= ?ts ?lo)]
                            [(< ?ts ?hi)]
                            [$s ?t :spend/amount ?amt] [$s ?t :spend/user ?u]
                            [$k ?c :cust/pos ?u] [$k ?c :cust/state ?st]]}
        count-q   '{:find [?st (count ?t)]
                    :in [$k $s]
                    :where [[$s ?t :spend/user ?u]
                            [$k ?c :cust/pos ?u] [$k ?c :cust/state ?st]]}
        ;; Enough for the split plan, not for the whole join's rows.
        small     #(assoc-in % [:query-source :limits :retained-bytes]
                             (* 48 1024 1024))
        off       #(assoc-in % [:query-source :planning :pre-aggregate?]
                             false)]
    (doseq [[q args n] [[sum-q [customers provider 100 40000] 4]
                        [count-q [customers provider] 4]
                        [(assoc count-q :having '[[(> (count ?t) 8000)]])
                         [customers provider] 3]]]
      (let [whole (apply d/q (off q) args)
            q     (small q)
            split (apply d/q q args)
            plan  (apply d/explain {:run? true} q args)]
        (is (= :query-source/limit (category #(apply d/q (off q) args))))
        (is (= n (count split)))
        ;; Aggregate results come back as a set or a vector depending on
        ;; the plan, with or without the rewrite.
        (is (= (set whole) (set split)) (pr-str (:find q)))
        ;; PostgreSQL grouped the source part; the outer query never read
        ;; the spend table.
        (is (= '?u (first (get-in plan [:pre-aggregate :inner-query :find]))))
        (is (relational-plan? (get-in plan [:pre-aggregate :inner])))
        (is (not-any? #(= '$s (:source-symbol %)) (:cursors plan)))))
    ;; Without statistics the estimates cannot show the split is cheaper,
    ;; so a plan that fits is not split.
    (is (nil? (:pre-aggregate (d/explain {:run? true} sum-q
                                         customers provider 100 1700))))
    ;; With them, 7 groups against 39,900 rows split up front, in plans too.
    (sql! (str "ANALYZE " (table "spend")))
    (let [args [customers provider 100 40000]
          plan (apply d/explain {:run? false} sum-q args)]
      (is (= '[?u (sum ?amt)] (get-in plan [:pre-aggregate :inner-query
                                             :find])))
      (is (= (set (apply d/q (off sum-q) args)) (set (apply d/q sum-q args))))
      ;; The 7 per-user partial rows are not results: 4 states fit a limit
      ;; of 4 rows, and the limit still applies to the states.
      (let [rows #(assoc-in sum-q [:query-source :limits :result-rows] %)]
        (is (some? (:pre-aggregate (apply d/explain {:run? false} (rows 4)
                                          args))))
        (is (= (set (apply d/q (off sum-q) args))
               (set (apply d/q (rows 4) args))))
        (is (= :query-source/limit (category #(apply d/q (rows 3) args)))))
      ;; A join key given as a scalar input is bound once, unsplit.
      (let [keyed (update sum-q :in conj '?u)
            args  (conj args 2)]
        (is (nil? (:pre-aggregate (apply d/explain {:run? false} keyed args))))
        (is (= (set (apply d/q (off keyed) args))
               (set (apply d/q keyed args)))))
      ;; Explanations show the generated queries' shape: no authorization,
      ;; and no constants.
      (let [secret  (-> sum-q
                        (assoc-in [:query-source :authorization]
                                  {:principal-id :application
                                   :token        "secret-token-7"})
                        (update :where conj '[(> ?amt 1.11M)]))
            plan    (apply d/explain {:run? false} secret args)
            exposed (pr-str (:pre-aggregate plan))]
        (is (some? (:pre-aggregate plan)))
        (is (not (.contains (pr-str plan) "secret-token-7")))
        (is (not (.contains exposed "1.11")))
        (is (not-any? #(contains? (get-in plan [:pre-aggregate %])
                                  :query-source)
                      [:inner-query :outer-query]))
        (is (some #{'[(> ?amt _)]}
                  (get-in plan [:pre-aggregate :inner-query :where])))
        (is (some #{'[$s ?t :spend/amount ?amt]}
                  (get-in plan [:pre-aggregate :inner-query :where]))))
      ;; Estimates and execution run in separate runtimes but share one
      ;; request limit: a limit below what the providers saw fails.
      (let [stats  #(reduce + (map (comp :external-requests pg/statistics)
                                   [provider customers]))
            before (stats)
            _      (apply d/q sum-q args)
            used   (- (stats) before)]
        (is (= :query-source/limit
               (category #(apply d/q
                                 (assoc-in sum-q
                                           [:query-source :limits
                                            :external-requests]
                                           (dec used))
                                 args)))))
      ;; A filter on the rest lets placement restrict the source by the
      ;; rest's keys. Counting them would acquire the rest's sources outside
      ;; the query, so the placed plan runs.
      (let [ca (update sum-q :where conj '[(= ?st "CA")])]
        (is (nil? (:pre-aggregate (apply d/explain {:run? false} ca args))))
        (is (= (set (apply d/q (off ca) args)) (set (apply d/q ca args)))))
      ;; Planning acquires only the aggregated source: customers in a file
      ;; that can be acquired once still answer, split or placed.
      (let [dir      (str (java.nio.file.Files/createTempDirectory
                            "pre-aggregate"
                            (make-array java.nio.file.attribute.FileAttribute
                                        0)))
            path     (str dir "/customers.ednl")
            _        (.mkdirs (java.io.File. dir "spools"))
            _        (spit path
                           (apply str
                                  (for [[pos state] [[1 "CA"] [1 "CA"]
                                                     [2 "CA"] [2 "NY"]
                                                     [3 "NY"] [4 "WA"]
                                                     [5 "WA"] [0 "OR"]
                                                     [9 "OR"]]]
                                    (str (pr-str {:pos pos :state state})
                                         "\n"))))
            field    (fn [type name]
                       {:type        type
                        :extraction  {:shape      :value
                                      :expression [:field name]}
                        :cardinality :one
                        :null        :absent
                        :conversion  {:version 1}})
            accepted (file/accept-mapping
                       {:relation-id        :test/customer-file
                        :source-instance-id (UUID/randomUUID)
                        :domain             :customer
                        :identity-epoch     0
                        :identity-attribute :cust/id
                        :scope              {:id "customers:all" :kind :full
                                             :parameters {}}
                        :attributes         {:cust/pos (field :long :pos)
                                             :cust/state
                                             (field :string :state)}}
                       (file/manifest path (UUID/randomUUID)))
            once     #(file/source accepted
                                   {:path               path
                                    :compute-context-id :test/customer-file
                                    :reopen             :once
                                    :spool-directory    (str dir "/spools")})
            expected (fn [q]
                       (set (apply d/q (off q) customers (rest args))))]
        (doseq [q [sum-q (update sum-q :where conj '[(= ?st "CA")])]]
          (is (= (expected q) (set (apply d/q q (once) (rest args))))
              (pr-str (:where q)))
          (is (map? (apply d/explain {:run? false} q (once) (rest args))))))
      ;; A collection input restricts the source's rows before grouping, so
      ;; it keeps the whole query: ts 1 is user 1 (CA, 1.25) and ts 2 user
      ;; 2 (CA and NY, 2.50).
      (let [listed (assoc sum-q
                          :in '[$k $s [?ts ...]]
                          :where (into '[[$s ?t :spend/ts ?ts]]
                                       (drop 3 (:where sum-q))))
            args   [customers provider [1 2]]]
        (is (nil? (:pre-aggregate (apply d/explain {:run? false} listed args))))
        (is (= #{["CA" 3.75M] ["NY" 2.50M]}
               (set (apply d/q listed args))
               (set (apply d/q (off listed) args))))))
    (is (zero? (:live-sessions (pg/statistics provider))))))

(deftest wide-tables-map-every-column-and-sessions-open-small
  ;; IEEE-CIS has 339 feature columns in one table. PostgreSQL allows 1600,
  ;; and every one can be mapped, with statistics, in one relation.
  (let [n     339
        cols  (mapv #(str "v" %) (range n))]
    (sql! (str "CREATE TABLE " (table "wide") " (id bigint PRIMARY KEY, "
               (str/join ", " (map #(str % " bigint") cols)) ")"))
    (sql! (str "INSERT INTO " (table "wide") " SELECT i, "
               (str/join ", " (map-indexed (fn [j _] (str "i * " j)) cols))
               " FROM generate_series(1, 20) i"))
    (sql! (str "ANALYZE " (table "wide")))
    (let [attrs    (into {} (map #(vector (keyword "wide" %) %)) cols)
          provider (pg/source (accept-relation "wide" attrs) *profile*)]
      ;; Row i holds i * j in column vj.
      (is (= #{[6 1014]}
             (d/q '[:find ?a ?c :in $w :where [$w ?e :wide/v1 3]
                    [$w ?e :wide/v2 ?a] [$w ?e :wide/v338 ?c]]
                  provider)))))
  ;; A session reserves its connection, not 8 MiB: four sources in four
  ;; compute contexts open within 16 MiB.
  (sql! (str "CREATE TABLE " (table "tiny")
             " (id bigint PRIMARY KEY, v bigint)"))
  (sql! (str "INSERT INTO " (table "tiny") " VALUES (1, 10), (2, 20)"))
  (let [sources (vec (for [i (range 4)]
                       (pg/source (accept-relation "tiny" {:tiny/v "v"}
                                                   {:relation-id
                                                    (keyword "tiny"
                                                             (str "r" i))})
                                  (assoc *profile* :compute-context-id
                                         (keyword "tiny" (str "c" i))))))
        q       '{:find  [?v]
                  :in    [$a $b $c $d]
                  :where [[$a ?w :tiny/v ?v] [$b ?x :tiny/v ?v]
                          [$c ?y :tiny/v ?v] [$d ?z :tiny/v ?v]]
                  :query-source {:limits {:retained-bytes 16777216}}}]
    (is (= #{[10] [20]} (set (apply d/q q sources))))))

(deftest computed-keys-run-on-relational-rows
  ;; IEEE-CIS builds a customer key from columns: the patterns run as one
  ;; statement and the functions on its rows, with native arithmetic.
  (sql! (str "CREATE TABLE " (table "readings")
             " (id bigint PRIMARY KEY, card bigint NOT NULL, addr bigint,"
             " dt bigint NOT NULL, d1 float8)"))
  (let [d1   (fn [i] (case (long i) 1 -0.0 2 0.0 3 Double/NaN 4 nil
                       (double (mod i 4))))
        rows (for [i (range 1 41)]
               [i (mod i 3) (when-not (zero? (mod i 7)) (mod i 2))
                (+ 5 (* i 86400)) (d1 i)])]
    (doseq [[i c a dt d] rows]
      (sql! (str "INSERT INTO " (table "readings") " VALUES (" i ", " c ", "
                 (or a "NULL") ", " dt ", "
                 (cond (nil? d) "NULL"
                       (Double/isNaN d) "'NaN'"
                       :else (str "'" d "'::float8")) ")")))
    (let [provider (pg/source (accept-relation "readings"
                                               {:r/card "card" :r/addr "addr"
                                                :r/dt "dt" :r/d1 "d1"})
                              *profile*)
          rules    '[[(customer-key ?t ?k)
                      [$r ?t :r/card ?c] [$r ?t :r/addr ?a]
                      [$r ?t :r/dt ?dt] [$r ?t :r/d1 ?d1]
                      [(quot ?dt 86400) ?day] [(- ?day ?d1) ?start]
                      [(tuple ?c ?a ?start) ?k]]]
          ;; NaN equals nothing, so compare its keys by their text.
          text     #(mapv (fn [x] (if (and (double? x) (Double/isNaN x))
                                    :nan x)) %)
          expected (set (for [[_ c a dt d] rows
                              :when (and a (some? d))]
                          (text [c a (- (quot dt 86400) d)])))
          keys-q   '{:find [?k] :in [$r %] :where [(customer-key ?t ?k)]}
          rows-q   '{:find [?t ?k] :in [$r %] :where [(customer-key ?t ?k)]}
          inlined  {:find  '[?k]
                    :in    '[$r]
                    :where (vec (drop 1 (first rules)))}]
      (is (= expected (set (map (comp text first)
                                (d/q keys-q provider rules)))))
      (is (= expected (set (map (comp text first) (d/q inlined provider)))))
      (is (= (count (for [[_ _ a _ d] rows :when (and a (some? d))] 1))
             (count (d/q rows-q provider rules))))
      (doseq [[q args] [[keys-q [provider rules]] [rows-q [provider rules]]
                        [inlined [provider]]]]
        (is (relational-plan? (apply d/explain {:run? true} q args))
            (pr-str (:find q))))
      ;; A double is only projected: its sign and NaN come back as stored.
      (let [values (into {} (d/q '{:find [?i ?x] :in [$r]
                                   :where [[$r ?t :row/id ?i]
                                           [$r ?t :r/d1 ?d1]
                                           [(identity ?d1) ?x]]}
                                 provider))]
        (is (= -0.0 (values 1)))
        (is (neg? (Math/copySign 1.0 (double (values 1)))))
        (is (pos? (Math/copySign 1.0 (double (values 2)))))
        (is (Double/isNaN (values 3))))
      ;; Comparing a double keeps the core path, with the same answer.
      (let [q '{:find  [?i ?s]
                :in    [$r]
                :where [[$r ?t :row/id ?i] [$r ?t :r/d1 ?d1]
                        [(> ?d1 1.5)] [(* ?d1 2) ?s]]}]
        (is (= (set (for [[i _ _ _ d] rows
                          :when (and (some? d) (> d 1.5))]
                      [i (* d 2)]))
               (set (d/q q provider))))
        (is (not (relational-plan? (d/explain {:run? true} q provider))))))))

(deftest keyed-joins-drop-distinct-only-when-keys-fix-rows
  ;; A sale matches one price through the full key, and every week's price
  ;; through a partial one: counts would grow if the statement kept a row
  ;; per match.
  (sql! (str "CREATE TABLE " (table "sales")
             " (id bigint PRIMARY KEY, store text NOT NULL,"
             " item text NOT NULL, week bigint NOT NULL)"))
  (sql! (str "CREATE TABLE " (table "prices")
             " (store text, item text, week bigint, price numeric(6,2),"
             " PRIMARY KEY (store, item, week))"))
  (sql! (str "INSERT INTO " (table "sales")
             " SELECT i, 's' || (i % 3), 'i' || (i % 5), i % 4"
             " FROM generate_series(1, 60) i"))
  (sql! (str "INSERT INTO " (table "prices")
             " SELECT 's' || s, 'i' || t, w, s + t + w"
             " FROM generate_series(0, 2) s, generate_series(0, 4) t,"
             " generate_series(0, 3) w"))
  (let [sales  (pg/source (accept-relation "sales"
                                           {:sale/store "store"
                                            :sale/item "item"
                                            :sale/week "week"})
                          *profile*)
        prices (pg/source (accept-relation "prices"
                                           {:price/store "store"
                                            :price/item "item"
                                            :price/week "week"
                                            :price/value "price"}
                                           {:relation-id :test/prices
                                            :identity-attribute :price/id})
                          *profile*)
        full   '{:find  [(count ?s)]
                 :in    [$s $p]
                 :where [[$s ?s :sale/store ?st] [$s ?s :sale/item ?it]
                         [$s ?s :sale/week ?w]
                         [$p ?p :price/store ?st] [$p ?p :price/item ?it]
                         [$p ?p :price/week ?w] [$p ?p :price/value ?v]]}
        part   '{:find  [?s ?st]
                 :in    [$s $p]
                 :where [[$s ?s :sale/store ?st] [$s ?s :sale/item ?it]
                         [$p ?p :price/store ?st] [$p ?p :price/item ?it]]}]
    (is (= [[60]] (vec (d/q full sales prices))))
    (is (relational-plan? (d/explain {:run? true} full sales prices)))
    (is (= 60 (count (d/q part sales prices))))
    (is (= [[60]] (vec (d/q (assoc part :find '[(count ?s)])
                            sales prices))))))

(deftest fact-negations-run-as-not-exists
  ;; Some order SKUs are missing from the catalog, some are retired, and
  ;; NULLs on both sides are absent facts.
  (sql! (str "CREATE TABLE " (table "lines")
             " (id bigint PRIMARY KEY, sku text, qty bigint)"))
  (sql! (str "CREATE TABLE " (table "catalog")
             " (id bigint PRIMARY KEY, sku text, status text)"))
  (sql! (str "INSERT INTO " (table "lines")
             " SELECT i, CASE WHEN i % 7 = 0 THEN NULL ELSE 'k' || (i % 9)"
             " END, i % 3 FROM generate_series(1, 40) i"))
  (sql! (str "INSERT INTO " (table "catalog")
             " SELECT i, CASE WHEN i = 5 THEN NULL ELSE 'k' || i END,"
             " CASE WHEN i % 2 = 0 THEN 'retired' ELSE 'live' END"
             " FROM generate_series(1, 6) i"))
  (let [sources (fn [profile]
                  [(pg/source (accept-relation "lines"
                                               {:order/sku "sku"
                                                :order/qty "qty"})
                              profile)
                   (pg/source (accept-relation "catalog"
                                               {:sku/code "sku"
                                                :sku/status "status"}
                                               {:relation-id :test/skus
                                                :identity-attribute :sku/id})
                              profile)])
        queries
        '[{:find  [?e ?v]
           :in    [$o $k]
           :where [[$o ?e :order/sku ?v] (not [$k ?x :sku/code ?v])]}
          {:find  [?e]
           :in    [$o $k]
           :where [[$o ?e :order/sku ?v]
                   (not [$k ?x :sku/code ?v] [$k ?x :sku/status "retired"])]}
          {:find  [?v]
           :in    [$o $k]
           :where [[$o ?e :order/sku ?v] (not [$o ?e :order/qty 0])]}
          {:find  [(count ?e)]
           :in    [$o $k]
           :where [[$o ?e :order/sku ?v] [$o ?e :order/qty ?q]
                   (not [$k ?x :sku/code ?v] [$k ?x :sku/status ?s])]}]]
    (doseq [q queries]
      (let [expected (set (apply d/q q (sources (assoc *profile*
                                                       :relational? false))))]
        (is (seq expected) (pr-str q))
        (is (= expected (set (apply d/q q (sources *profile*)))) (pr-str q))
        (is (relational-plan? (apply d/explain {:run? true} q
                                     (sources *profile*)))
            (pr-str q))))))

(deftest not-exists-keeps-shadowed-inputs-private
  (let [q '[:find ?n :in $s ?v
            :where [$s ?id :order/id ?n]
            (not-join [?id] [$s ?id :order/owner ?v]
                            [$s ?id :order/status "paid"])]]
    (is (= #{[3]} (set (d/q q (source {:relational? false}) 8))))
    (is (= #{[3]} (set (d/q q (source) 8))))
    (is (relational-plan? (d/explain {:run? true} q (source) 8)))))

(deftest constant-bindings-inside-negations-are-projections
  ;; Each body of retailer-of binds a constant it never uses, as Song's
  ;; hierarchy rules do; variables on channel X are the ones no body names.
  (sql! (str "CREATE TABLE " (table "media")
             " (id bigint PRIMARY KEY, kind text, channel text)"))
  (sql! (str "INSERT INTO " (table "media")
             " SELECT i, CASE WHEN i % 2 = 0 THEN 'R' ELSE 'O' END,"
             " (ARRAY['A', 'W', 'X'])[1 + i % 3]"
             " FROM generate_series(1, 30) i"))
  (let [media    (pg/source (accept-relation "media"
                                             {:media/kind "kind"
                                              :media/channel "channel"})
                            *profile*)
        rules    '[[(retailer-of ?v ?r) [$m ?v :media/channel "A"]
                    [(ground "AMAZON") ?r]]
                   [(retailer-of ?v ?r) [$m ?v :media/channel "W"]
                    [(ground "WALMART") ?r]]]
        called   '{:find  [?id]
                   :in    [$m %]
                   :where [[$m ?v :media/kind "R"] [$m ?v :row/id ?id]
                           (not (retailer-of ?v _))]}
        expanded '{:find  [?id]
                   :in    [$m]
                   :where [[$m ?v :media/kind "R"] [$m ?v :row/id ?id]
                           (not [$m ?v :media/channel "A"]
                                [(ground "AMAZON") ?r])
                           (not [$m ?v :media/channel "W"]
                                [(ground "WALMART") ?r])]}
        ids      #(set (map first %))]
    (is (= #{2 8 14 20 26} (ids (d/q called media rules))))
    (is (= #{2 8 14 20 26} (ids (d/q expanded media))))))

(deftest functions-inside-negations-evaluate-as-natively
  ;; Values have gaps, a zero divisor and the largest long, so lookups by
  ;; computed keys both find and miss, and some calls throw.
  (sql! (str "CREATE TABLE " (table "nums")
             " (id bigint PRIMARY KEY, n bigint, m bigint)"))
  (sql! (str "INSERT INTO " (table "nums") " VALUES"
             " (1, 0, 2), (2, 1, 2), (3, 2, 4), (4, 4, 4), (5, 5, NULL),"
             " (6, 7, 9223372036854775807), (7, NULL, 3), (8, 3, 4)"))
  (let [rows  [[1 0 2] [2 1 2] [3 2 4] [4 4 4] [5 5 nil]
               [6 7 Long/MAX_VALUE] [7 nil 3] [8 3 4]]
        conn  (d/create-conn nil)
        _     (d/transact! conn (for [[id n m] rows]
                                  (cond-> {:db/id (- id) :row/id id}
                                    n (assoc :num/n n)
                                    m (assoc :num/m m))))
        eager (d/db conn)
        nums  (pg/source (accept-relation "nums" {:num/n "n" :num/m "m"})
                         *profile*)
        ;; Natively an ArithmeticException; through a source, its error.
        run   #(try (set (d/q %1 %2))
                    (catch ArithmeticException _ :arithmetic)
                    (catch clojure.lang.ExceptionInfo e
                      (if (= :query-source/arithmetic (:error (ex-data e)))
                        :arithmetic
                        (throw e))))
        [successor chained pair divisor overflow lookup]
        '[[:find ?n :in $s
           :where [$s ?e :num/n ?n]
           (not [(+ ?n 1) ?k] [$s ?x :num/n ?k])]
          [:find ?n :in $s
           :where [$s ?e :num/n ?n]
           (not [(* ?n 2) ?d] [(- ?d 1) ?k] [$s ?x :num/n ?k])]
          [:find ?n ?m :in $s
           :where [$s ?e :num/n ?n] [$s ?e :num/m ?m]
           (not [(tuple ?n ?m) ?k] [(contains? #{[1 2] [4 4]} ?k)])]
          [:find ?n :in $s
           :where [$s ?e :num/n ?n]
           (not [(quot 12 ?n) ?q] [(> ?q 3)])]
          [:find ?m :in $s
           :where [$s ?e :num/m ?m]
           (not [(+ ?m 1) ?k] [$s ?x :num/n ?k])]
          [:find ?m :in $s
           :where [$s ?e :num/m ?m] [(< ?m 100)]
           (not [(- ?m 1) ?k] [$s ?x :num/n ?k] [(quot ?k 2) ?h]
                [(= ?h 1)])]]]
    (doseq [q [successor chained pair divisor overflow lookup]]
      (is (= (run q eager) (run q nums)) (pr-str q)))
    ;; Answers, not two errors, where the calls cannot throw.
    (is (= #{[5] [7]} (run successor nums)))
    (is (set? (run chained nums)))
    (is (= #{[0 2] [2 4] [3 4] [7 Long/MAX_VALUE]} (run pair nums)))
    (is (set? (run lookup nums)))
    ;; A zero divisor and an overflowing sum throw, as they do natively.
    (is (= :arithmetic (run divisor nums)))
    (is (= :arithmetic (run overflow nums)))))

(deftest having-compares-aggregates-with-grouping-values
  ;; Each owner declares a card count; owners 2 and 4 declare a wrong one.
  (sql! (str "CREATE TABLE " (table "owners")
             " (id bigint PRIMARY KEY, declared bigint)"))
  (sql! (str "CREATE TABLE " (table "owned")
             " (id bigint PRIMARY KEY, owner bigint)"))
  (sql! (str "INSERT INTO " (table "owners")
             " VALUES (1, 1), (2, 3), (3, 2), (4, 1)"))
  (sql! (str "INSERT INTO " (table "owned")
             " VALUES (1, 1), (2, 2), (3, 3), (4, 3), (5, 4), (6, 4)"))
  (let [owners (pg/source (accept-relation "owners"
                                           {:owner/declared "declared"})
                          *profile*)
        owned  (pg/source (accept-relation "owned" {:owned/owner "owner"}
                                           {:relation-id :test/owned
                                            :identity-attribute :owned/id})
                          *profile*)
        q      '{:find   [?o ?n (count ?k)]
                 :in     [$o $k]
                 :where  [[$o ?c :row/id ?o] [$o ?c :owner/declared ?n]
                          [$k ?k :owned/owner ?o]]
                 :having [[(not= (count ?k) ?n)]]}]
    (is (= #{[2 3 1] [4 1 2]} (set (d/q q owners owned))))))

(deftest native-negations-exclude-their-values-in-sql
  ;; The native body holds spellings with quotes and backslashes, and a
  ;; code of the wrong type, which matches no bigint and excludes nothing.
  (sql! (str "CREATE TABLE " (table "visits")
             " (id bigint PRIMARY KEY, city text NOT NULL,"
             " code bigint NOT NULL)"))
  (sql! (str "INSERT INTO " (table "visits") " VALUES"
             " (1, 'a\"b', 1), (2, 'c\\d', 2), (3, 'plain', 3),"
             " (4, 'plain', 4), (5, 'other', 1), (6, 'x', 7)"))
  (let [conn   (d/create-conn nil)
        _      (d/transact! conn [{:ref/city "a\"b" :ref/code 1}
                                  {:ref/city "c\\d" :ref/code 2}
                                  {:ref/city "plain" :ref/code 3}
                                  {:ref/city "x" :ref/code "7"}])
        native (d/db conn)
        visits (pg/source (accept-relation "visits"
                                           {:visit/city "city"
                                            :visit/code "code"})
                          *profile*)
        q      '{:find  [?id]
                 :in    [$ $v]
                 :where [[$v ?e :row/id ?id] [$v ?e :visit/city ?c]
                         [$v ?e :visit/code ?k]
                         (not [?r :ref/city ?c] [?r :ref/code ?k])]}]
    (is (= #{[4] [5] [6]} (set (d/q q native visits))))
    ;; Only the survivors leave PostgreSQL.
    (is (= 3 (read-rows (d/explain {:run? true} q native visits))))
    (d/close conn)))
