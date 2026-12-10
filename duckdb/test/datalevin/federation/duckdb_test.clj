(ns datalevin.federation.duckdb-test
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [datalevin.core :as d]
            [datalevin.federation.duckdb :as duckdb]
            [datalevin.federation.duckdb.jdbc :as transport]
            [datalevin.federation.sql.jdbc :as jdbc]
            [datalevin.federation.entity-ref :as ref]
            [datalevin.util :as u])
  (:import [java.sql DriverManager SQLException]))

(def ^:dynamic *profile* nil)
(def ^:dynamic *source-id* nil)

(defn- sql! [& statements]
  ;; A writer needs the shared read-only instance to be closed first.
  (duckdb/release! *profile*)
  (with-open [conn (DriverManager/getConnection (str "jdbc:duckdb:" (:path *profile*)))
              statement (.createStatement conn)]
    (doseq [sql statements] (.execute statement ^String sql))))

(use-fixtures :each
  (fn [f]
    (Class/forName "org.duckdb.DuckDBDriver")
    (let [dir (u/tmp-dir (str "federation-duckdb-" (random-uuid)))]
      (.mkdirs (io/file dir))
      (binding [*profile* {:path (str dir "/federation.duckdb") :compute-context-id :test/duckdb}
                *source-id* (random-uuid)]
        (try
          (sql! "CREATE TABLE orders (id BIGINT PRIMARY KEY, team INTEGER NOT NULL, title VARCHAR, amount DECIMAL(10,2))"
                "INSERT INTO orders VALUES (1, 7, 'Ada', 12.50), (2, 8, 'Grace', 40.00), (3, 7, NULL, 6.25)"
                "CREATE TABLE teams (id BIGINT PRIMARY KEY, name VARCHAR)"
                "INSERT INTO teams VALUES (7, 'Research'), (8, 'Operations')")
          (f)
          (finally (duckdb/release! *profile*) (u/delete-files dir)))))))

(defn- accept [table name id attributes]
  (duckdb/accept-mapping (duckdb/discover *profile* table)
    {:source-instance-id *source-id* :relation-id name :identity-attribute id :attributes attributes}))

(defn- orders []
  (accept ["main" "orders"] :sales/orders :order/id
          {:order/team "team" :order/title "title" :order/amount "amount"}))

(defn- category [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (:error (ex-data e)))))

(deftest scans-scalars-and-omits-sql-nulls
  (let [source (duckdb/source (orders) *profile*)
        q '{:find [?id ?name ?amount] :in [$orders]
            :where [[$orders ?e :order/id ?id] [$orders ?e :order/title ?name]
                    [$orders ?e :order/amount ?amount]]
            :query-source {:limits {:batch-rows 1 :batch-bytes 65536}}}]
    (is (= #{[1 "Ada" 12.50M] [2 "Grace" 40.00M]} (d/q q source)))
    (is (= #{[1] [2] [3]}
           (d/q '[:find ?id :in $orders :where [$orders _ :order/id ?id]] source)))))

(deftest parameterized-lookups-and-native-join
  (let [source (duckdb/source (orders) *profile*)
        q '[:find ?title :in $orders ?id :where
            [$orders ?order :order/id ?id] [$orders ?order :order/title ?title]]
        conn (d/create-conn nil {:choice/id {:db/valueType :db.type/long}}
                            {:kv-opts {:inmemory? true}})]
    (try
      (is (= #{["Grace"]} (d/q q source 2)))
      (is (empty? (d/q q source 9)))
      (is (empty? (d/q q source 3)))
      (is (= 1 (get-in (d/explain {:run? true} q source 2) [:cursors 0 :metrics :read-rows])))
      (d/transact! conn [{:choice/id 1 :choice/label "include"}
                         {:choice/id 2 :choice/label "also include"}
                         {:choice/id 9 :choice/label "missing"}])
      (is (= #{["Ada" "include"] ["Grace" "also include"]}
             (d/q '[:find ?title ?label :in $ $orders :where
                    [?selection :choice/label ?label] [?selection :choice/id ?id]
                    [$orders ?order :order/id ?id] [$orders ?order :order/title ?title]]
                  @conn source)))
      (finally (d/close conn)))))

(deftest shares-a-snapshot-across-accepted-tables
  (let [order-source (duckdb/source (orders) *profile*)
        team-source (duckdb/source (accept ["main" "teams"] :sales/teams :team/id {:team/name "name"}) *profile*)]
    (is (= #{["Ada" "Research"] ["Grace" "Operations"]}
           (d/q '[:find ?title ?team-name :in $orders $teams :where
                  [$orders ?order :order/title ?title] [$orders ?order :order/team ?key]
                  [$teams ?team :team/id ?key] [$teams ?team :team/name ?team-name]]
                order-source team-source)))))

(deftest composite-and-quoted-identities
  (sql! "CREATE TABLE \"odd\"\"name\" (tenant VARCHAR, \"row id\" INTEGER, \"the flag\" BOOLEAN, PRIMARY KEY (tenant, \"row id\"))"
        "INSERT INTO \"odd\"\"name\" VALUES ('a', 1, true), ('b', 1, false)")
  (let [source (duckdb/source (accept ["main" "odd\"name"] :test/odd :odd/key {:odd/flag "the flag"}) *profile*)
        query '[:find ?e ?flag :in $s ?key :where [$s ?e :odd/key ?key] [$s ?e :odd/flag ?flag]]
        [entity flag] (first (d/q query source ["a" 1]))]
    (is (= ["a" 1] (ref/key-tuple entity)))
    (is (true? flag))
    (is (empty? (d/q query source ["x' OR 1=1 --" 1])))
    (is (= #{[true]}
           (d/q '[:find ?flag :in $s ?entity :where [$s ?entity :odd/flag ?flag]] source entity)))))

(deftest uuid-keys-and-provider-column-types
  (let [id #uuid "5c39a9e6-a6cb-4576-a46b-641152fe1043"]
    (sql! "CREATE TABLE metrics (id UUID PRIMARY KEY, small UTINYINT, wide UINTEGER, score FLOAT, scale DOUBLE)"
          (str "INSERT INTO metrics VALUES ('" id "', 255, 4294967295, 1.5, 2.5)"))
    (let [source (duckdb/source
                   (accept ["main" "metrics"] :test/metrics :metric/id
                           {:metric/small "small" :metric/wide "wide" :metric/score "score" :metric/scale "scale"})
                   *profile*)
          query '[:find ?small ?wide ?score ?scale :in $s ?id :where
                  [$s ?e :metric/id ?id] [$s ?e :metric/small ?small] [$s ?e :metric/wide ?wide]
                  [$s ?e :metric/score ?score] [$s ?e :metric/scale ?scale]]]
      (is (= #{[255 4294967295 (float 1.5) 2.5]} (d/q query source id)))
      (is (empty? (d/q query source (random-uuid)))))))

(deftest read-only-and-schema-validation
  (let [accepted (orders)
        source (duckdb/source accepted *profile*)
        query '[:find ?name :in $s :where [$s _ :order/title ?name]]]
    (sql! "ALTER TABLE orders ADD COLUMN ignored VARCHAR")
    (is (= #{["Ada"] ["Grace"]} (d/q query source)))
    (sql! "ALTER TABLE orders ALTER COLUMN title SET DATA TYPE BLOB")
    (is (= :query-source/stale-definition (category #(d/q query source))))
    (is (= :query-source/invalid
           (category #(duckdb/source accepted (update *profile* :path str ";access_mode=READ_WRITE")))))))

(deftest resource-limits-release-file-and-cursors
  (let [accepted (orders)
        small (duckdb/source accepted (assoc *profile* :max-row-bytes 8))
        q '[:find ?name :in $s :where [$s _ :order/title ?name]]]
    (sql! "UPDATE orders SET title = repeat('x', 10000) WHERE id = 1")
    (is (= :query-source/limit (category #(d/q q small))))
    (is (= :query-source/limit
           (category #(d/q '{:find [?name] :in [$s] :where [[$s _ :order/title ?name]]
                             :query-source {:limits {:external-requests 1}}} small))))
    (sql! "UPDATE orders SET title = 'ok' WHERE id = 1")
    (is (= #{["ok"] ["Grace"]} (d/q q small)))))

(deftest streams-an-attribute-larger-than-the-query-memory-budget
  (sql! "CREATE TABLE messages (id BIGINT PRIMARY KEY, label VARCHAR, weight DECIMAL(18,2))"
        "INSERT INTO messages SELECT id, CASE WHEN id = 11999 THEN 'selected' ELSE repeat('x', 256) END,
         id + 0.5 FROM range(40000) AS generated(id)")
  (let [accepted (accept ["main" "messages"] :test/messages :message/id
                         {:message/label "label" :message/weight "weight"})
        source (duckdb/source accepted (assoc *profile* :max-row-bytes 512))
        limits {:query-source {:limits {:retained-bytes 1048576 :batch-rows 64}}}
        ;; DECIMAL constants are matched in the JVM, so the scan reads every row.
        scan (d/explain {:run? true} (merge '{:find [?e] :in [$s]
                                              :where [[$s ?e :message/weight 39999.50M]]} limits) source)
        lookup (d/explain {:run? true} (merge '{:find [?e] :in [$s]
                                                :where [[$s ?e :message/label "selected"]]} limits) source)]
    (is (= 1 (:result-rows scan)))
    (is (= 40000 (get-in scan [:cursors 0 :metrics :read-rows])))
    ;; The known label is filtered in DuckDB.
    (is (= 1 (:result-rows lookup)))
    (is (= 1 (get-in lookup [:cursors 0 :metrics :read-rows])))))

(deftest batches-composite-dependent-lookups
  (sql! "CREATE TABLE cells (r INTEGER, c VARCHAR, v INTEGER, PRIMARY KEY (r, c))"
        "INSERT INTO cells SELECT i // 2, CASE WHEN i % 2 = 0 THEN 'even' ELSE 'odd' END, i FROM range(2000) g(i)")
  (let [source (duckdb/source (accept ["main" "cells"] :test/cells :cell/key {:cell/v "v"}) *profile*)
        conn (d/create-conn nil {:want/key {:db/valueType :db.type/tuple
                                            :db/tupleTypes [:db.type/long :db.type/string]}}
                            {:kv-opts {:inmemory? true}})
        q '[:find ?v :in $ $s :where [?w :want/key ?key] [$s ?e :cell/key ?key] [$s ?e :cell/v ?v]]]
    (try
      (d/transact! conn (vec (concat (for [r (range 700)] {:want/key [r "odd"]})
                                     [{:want/key [5000 "odd"]} {:want/key [3 "none"]}])))
      (is (= (set (for [r (range 700)] [(inc (* 2 r))])) (d/q q @conn source)))
      (let [cursors (:cursors (d/explain {:run? true} q @conn source))]
        (is (< (reduce + (map #(get-in % [:metrics :external-requests]) cursors)) 64)))
      (finally (d/close conn)))))

(deftest reuses-one-read-only-instance-per-file
  (let [path (.getAbsolutePath (io/file (:path *profile*)))
        accepted (orders)
        q '[:find ?name :in $s :where [$s _ :order/title ?name]]
        writer #(with-open [conn (DriverManager/getConnection (str "jdbc:duckdb:" path))
                            statement (.createStatement conn)]
                  (.execute statement "UPDATE orders SET title = 'written' WHERE id = 1"))]
    (is (= #{["Ada"] ["Grace"]} (d/q q (duckdb/source accepted *profile*))))
    (is (= 0 (transport/cached-sessions path)))
    (is (= #{["Ada"] ["Grace"]} (d/q q (duckdb/source accepted *profile*))))
    ;; The cached instance's shared lock keeps writers out until release.
    (is (thrown? SQLException (writer)))
    (duckdb/release! *profile*)
    (is (nil? (transport/cached-sessions path)))
    (writer)
    (is (= #{["written"] ["Grace"]} (d/q q (duckdb/source accepted *profile*))))
    (duckdb/release! *profile*)
    (is (= #{["written"] ["Grace"]} (d/q q (duckdb/source accepted (assoc *profile* :idle-ms 0)))))
    (is (nil? (transport/cached-sessions path)))
    (let [profile (jdbc/profile! transport/engine *profile*)
          connection (jdbc/connect! transport/engine profile)]
      (duckdb/release! *profile*)
      (is (= 1 (transport/cached-sessions path)))
      (jdbc/disconnect! transport/engine profile connection)
      (is (nil? (transport/cached-sessions path))))
    (is (= :query-source/invalid (category #(duckdb/source accepted (assoc *profile* :idle-ms -1)))))))

(defn- steps [q source & args]
  (mapcat :steps (:regions (apply d/explain {:run? true} q source args))))

(defn- read-rows [q source & args]
  (reduce + (map #(get-in % [:metrics :read-rows]) (:cursors (apply d/explain {:run? true} q source args)))))

(deftest fuses-patterns-and-pushes-predicates
  (sql! "CREATE TABLE words (id BIGINT PRIMARY KEY, w VARCHAR COLLATE NOCASE, n BIGINT, x DOUBLE)"
        "INSERT INTO words VALUES (1, 'apple', 1, 0.5), (2, 'Banana', 2, 1.5), (3, 'cherry', NULL, 2.5),
                                  (4, 'APPLE pie', 4, 3.5), (5, 'éclair', 5, 4.5), (6, 'b', 6, 'NaN')")
  (let [source (duckdb/source (accept ["main" "words"] :test/words :word/id {:word/w "w" :word/n "n" :word/x "x"})
                              *profile*)
        q (fn [predicate] {:find '[?w] :in '[$s]
                           :where [['$s '?e :word/w '?w] ['$s '?e :word/n '?n] ['$s '?e :word/x '?x] [predicate]]})
        words #(set (map first (d/q (q %) source)))]
    (is (= [#{0 1 2}] (map :covers (steps (q '(> ?n 0)) source))))
    (is (= #{"apple" "Banana" "APPLE pie" "éclair" "b"} (words '(> ?n 0))) "a null attribute removes its row")
    (is (= #{"APPLE pie" "éclair" "b"} (words '(> ?n 3))))
    (is (= 3 (read-rows (q '(> ?n 3)) source)))
    (testing "NaN sorts above every double in DuckDB; core removes it"
      (is (= #{"APPLE pie" "éclair"} (words '(> ?x 3.0))))
      (is (= #{"apple" "Banana"} (words '(< ?x 2.0)))))
    (testing "an ASCII cutoff uses binary order despite the column's collation"
      (is (= #{"apple" "Banana" "APPLE pie"} (words '(< ?w "b"))))
      (is (= 3 (read-rows (q '(< ?w "b")) source))))
    (testing "LIKE follows a NOCASE collation, and core removes the extra rows"
      (is (= #{"apple"} (words '(like ?w "app%"))))
      (is (= 2 (read-rows (q '(like ?w "app%")) source))))
    (is (= 6.0 (get-in (first (steps '[:find ?w :in $s :where [$s ?e :word/w ?w]] source)) [:estimate :rows])))))
