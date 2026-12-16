(ns datalevin.federation.duckdb-test
  (:require
   [clojure.java.io :as io]
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
   [datalevin.federation.duckdb :as duckdb]
   [datalevin.federation.duckdb.jdbc :as transport]
   [datalevin.federation.sql :as sql]
   [datalevin.federation.sql.jdbc :as jdbc]
   [datalevin.federation.entity-ref :as ref]
   [datalevin.federation.numeric-aggregates :as numeric]
   [datalevin.util :as u])
  (:import
   [java.nio.file CopyOption Files StandardCopyOption]
   [java.sql DriverManager SQLException]))

(def ^:dynamic *profile* nil)
(def ^:dynamic *source-id* nil)

(defn- sql!
  [& statements]
  ;; A writer needs the shared read-only instance to be closed first.
  (duckdb/release! *profile*)
  (with-open [conn      (DriverManager/getConnection (str "jdbc:duckdb:"
                                                          (:path *profile*)))
              statement (.createStatement conn)]
    (doseq [sql statements] (.execute statement ^String sql))))

(use-fixtures
  :each
  (fn [f]
    (Class/forName "org.duckdb.DuckDBDriver")
    (let [dir (u/tmp-dir (str "federation-duckdb-" (random-uuid)))]
      (.mkdirs (io/file dir))
      (binding [*profile*   {:path (str dir "/federation.duckdb")
                             :compute-context-id :test/duckdb}
                *source-id* (random-uuid)]
        (try
          (sql!
            (str "CREATE TABLE orders (id BIGINT PRIMARY KEY, team INTEGER NOT "
                 "NULL, title VARCHAR, amount DECIMAL(10,2))")
            (str "INSERT INTO orders VALUES (1, 7, 'Ada', 12.50), (2, 8, "
                 "'Grace', 40.00), (3, 7, NULL, 6.25)")
            "CREATE TABLE teams (id BIGINT PRIMARY KEY, name VARCHAR)"
            "INSERT INTO teams VALUES (7, 'Research'), (8, 'Operations')")
          (f)
          (finally (duckdb/release! *profile*) (u/delete-files dir)))))))

(defn- accept
  [table name id attributes]
  (duckdb/accept-mapping (duckdb/discover *profile* table)
                         {:source-instance-id *source-id*
                          :relation-id name
                          :identity-attribute id
                          :attributes attributes}))

(defn- orders
  []
  (accept ["main" "orders"]
          :sales/orders
          :order/id
          {:order/team "team" :order/title "title" :order/amount "amount"}))

(defn- category
  [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (:error (ex-data e)))))

(deftest scans-scalars-and-omits-sql-nulls
  (let [source (duckdb/source (orders) *profile*)
        q      '{:find [?id ?name ?amount]
                 :in [$orders]
                 :where [[$orders ?e :order/id ?id]
                         [$orders ?e :order/title ?name]
                         [$orders ?e :order/amount ?amount]]
                 :query-source {:limits {:batch-rows 1 :batch-bytes 65536}}}]
    (is (= #{[1 "Ada" 12.50M] [2 "Grace" 40.00M]} (d/q q source)))
    (is (= #{[1] [2] [3]}
           (d/q '[:find ?id :in $orders :where [$orders _ :order/id ?id]]
                source)))))

(deftest parameterized-lookups-and-native-join
  (let [source (duckdb/source (orders) *profile*)
        q      '[:find ?title :in $orders ?id :where
                 [$orders ?order :order/id ?id]
                 [$orders ?order :order/title ?title]]
        conn   (d/create-conn nil
                              {:choice/id {:db/valueType :db.type/long}}
                              {:kv-opts {:inmemory? true}})]
    (try (is (= #{["Grace"]} (d/q q source 2)))
         (is (empty? (d/q q source 9)))
         (is (empty? (d/q q source 3)))
         (is (= 1
                (get-in (d/explain {:run? true} q source 2)
                        [:cursors 0 :metrics :read-rows])))
         (d/transact! conn
                      [{:choice/id 1 :choice/label "include"}
                       {:choice/id 2 :choice/label "also include"}
                       {:choice/id 9 :choice/label "missing"}])
         (is (= #{["Ada" "include"] ["Grace" "also include"]}
                (d/q '[:find ?title ?label :in $ $orders :where
                       [?selection :choice/label ?label]
                       [?selection :choice/id ?id]
                       [$orders ?order :order/id ?id]
                       [$orders ?order :order/title ?title]]
                     @conn
                     source)))
         (finally (d/close conn)))))

(deftest shares-a-snapshot-across-accepted-tables
  (let [order-source (duckdb/source (orders) *profile*)
        team-source  (duckdb/source (accept ["main" "teams"]
                                            :sales/teams
                                            :team/id
                                            {:team/name "name"})
                                    *profile*)]
    (is (= #{["Ada" "Research"] ["Grace" "Operations"]}
           (d/q '[:find ?title ?team-name :in $orders $teams :where
                  [$orders ?order :order/title ?title]
                  [$orders ?order :order/team ?key]
                  [$teams ?team :team/id ?key]
                  [$teams ?team :team/name ?team-name]]
                order-source
                team-source)))))

(deftest composite-and-quoted-identities
  (sql!
    (str "CREATE TABLE \"odd\"\"name\" (tenant VARCHAR, \"row id\" INTEGER, "
         "\"the flag\" BOOLEAN, PRIMARY KEY (tenant, \"row id\"))")
    "INSERT INTO \"odd\"\"name\" VALUES ('a', 1, true), ('b', 1, false)")
  (let [source        (duckdb/source (accept ["main" "odd\"name"]
                                             :test/odd
                                             :odd/key
                                             {:odd/flag "the flag"})
                                     *profile*)
        query         '[:find ?e ?flag :in $s ?key :where [$s ?e :odd/key ?key]
                        [$s ?e :odd/flag ?flag]]
        [entity flag] (first (d/q query source ["a" 1]))]
    (is (= ["a" 1] (ref/key-tuple entity)))
    (is (true? flag))
    (is (empty? (d/q query source ["x' OR 1=1 --" 1])))
    (is (= #{[true]}
           (d/q '[:find ?flag :in $s ?entity :where
                  [$s ?entity :odd/flag ?flag]]
                source
                entity)))))

(deftest uuid-keys-and-provider-column-types
  (let [id #uuid "5c39a9e6-a6cb-4576-a46b-641152fe1043"]
    (sql!
      (str "CREATE TABLE metrics (id UUID PRIMARY KEY, small UTINYINT, wide "
           "UINTEGER, score FLOAT, scale DOUBLE)")
      (str "INSERT INTO metrics VALUES ('" id "', 255, 4294967295, 1.5, 2.5)"))
    (let [source (duckdb/source (accept ["main" "metrics"]
                                        :test/metrics
                                        :metric/id
                                        {:metric/small "small"
                                         :metric/wide "wide"
                                         :metric/score "score"
                                         :metric/scale "scale"})
                                *profile*)
          query  '[:find ?small ?wide ?score ?scale :in $s ?id :where
                   [$s ?e :metric/id ?id] [$s ?e :metric/small ?small]
                   [$s ?e :metric/wide ?wide]
                   [$s ?e :metric/score ?score] [$s ?e :metric/scale ?scale]]]
      (is (= #{[255 4294967295 (float 1.5) 2.5]} (d/q query source id)))
      (is (empty? (d/q query source (random-uuid)))))))

(deftest read-only-and-schema-validation
  (let [accepted (orders)
        source   (duckdb/source accepted *profile*)
        query    '[:find ?name :in $s :where [$s _ :order/title ?name]]]
    (sql! "ALTER TABLE orders ADD COLUMN ignored VARCHAR")
    (is (= #{["Ada"] ["Grace"]} (d/q query source)))
    (sql! "ALTER TABLE orders ALTER COLUMN title SET DATA TYPE BLOB")
    (is (= :query-source/stale-definition (category #(d/q query source))))
    (is (= :query-source/invalid
           (category
             #(duckdb/source
                accepted
                (update *profile* :path str ";access_mode=READ_WRITE")))))))

(deftest resource-limits-release-file-and-cursors
  (let [accepted (orders)
        small    (duckdb/source accepted (assoc *profile* :max-row-bytes 8))
        q        '[:find ?name :in $s :where [$s _ :order/title ?name]]]
    (sql! "UPDATE orders SET title = repeat('x', 10000) WHERE id = 1")
    (is (= :query-source/limit (category #(d/q q small))))
    (is (= :query-source/limit
           (category #(d/q '{:find [?name]
                             :in [$s]
                             :where [[$s _ :order/title ?name]]
                             :query-source {:limits {:external-requests 1}}}
                           small))))
    (sql! "UPDATE orders SET title = 'ok' WHERE id = 1")
    (is (= #{["ok"] ["Grace"]} (d/q q small)))))

(deftest streams-an-attribute-larger-than-the-query-memory-budget
  (sql!
    (str "CREATE TABLE messages (id BIGINT PRIMARY KEY, label VARCHAR, weight "
         "DECIMAL(18,2))")
    (str "INSERT INTO messages SELECT id, CASE WHEN id = 11999 THEN 'selected' "
         "ELSE repeat('x', 256) END,\n"
         "         id + 0.5 FROM range(40000) AS generated(id)"))
  (let [accepted (accept ["main" "messages"]
                         :test/messages
                         :message/id
                         {:message/label "label" :message/weight "weight"})
        source   (duckdb/source accepted (assoc *profile* :max-row-bytes 512))
        limits   {:query-source {:limits {:retained-bytes 1048576
                                          :batch-rows 64}}}
        ;; DECIMAL constants are matched in the JVM, so the scan reads
        ;; every row.
        scan     (d/explain {:run? true}
                            (merge '{:find [?e]
                                     :in [$s]
                                     :where [[$s ?e :message/weight 39999.50M]]}
                                   limits)
                            source)
        lookup   (d/explain {:run? true}
                            (merge '{:find [?e]
                                     :in [$s]
                                     :where [[$s ?e :message/label "selected"]]}
                                   limits)
                            source)]
    (is (= 1 (:result-rows scan)))
    (is (= 40000 (get-in scan [:cursors 0 :metrics :read-rows])))
    ;; The known label is filtered in DuckDB.
    (is (= 1 (:result-rows lookup)))
    (is (= 1 (get-in lookup [:cursors 0 :metrics :read-rows])))))

(deftest batches-composite-dependent-lookups
  (sql!
    "CREATE TABLE cells (r INTEGER, c VARCHAR, v INTEGER, PRIMARY KEY (r, c))"
    (str "INSERT INTO cells SELECT i // 2, CASE WHEN i % 2 = 0 THEN 'even' "
         "ELSE 'odd' END, i FROM range(2000) g(i)"))
  (let [source (duckdb/source
                 (accept ["main" "cells"] :test/cells :cell/key {:cell/v "v"})
                 *profile*)
        conn   (d/create-conn nil
                              {:want/key {:db/valueType :db.type/tuple
                                          :db/tupleTypes [:db.type/long
                                                          :db.type/string]}}
                              {:kv-opts {:inmemory? true}})
        q      '[:find ?v :in $ $s :where [?w :want/key ?key]
                 [$s ?e :cell/key ?key] [$s ?e :cell/v ?v]]]
    (try
      (d/transact! conn
                   (vec (concat (for [r (range 700)] {:want/key [r "odd"]})
                                [{:want/key [5000 "odd"]}
                                 {:want/key [3 "none"]}])))
      (is (= (set (for [r (range 700)] [(inc (* 2 r))])) (d/q q @conn source)))
      (let [cursors (:cursors (d/explain {:run? true} q @conn source))]
        (is (< (reduce +
                       (map #(get-in % [:metrics :external-requests]) cursors))
               64)))
      (finally (d/close conn)))))

(defn- replace-database!
  []
  (let [path      (:path *profile*)
        next-path (str path ".new")]
    (binding [*profile* (assoc *profile* :path next-path)]
      (sql! "CREATE TABLE teams (id BIGINT PRIMARY KEY, name VARCHAR)"
            "INSERT INTO teams VALUES (2, 'New')"))
    ;; A replacement can have the same modification time as the old file.
    (Files/setLastModifiedTime (.toPath (io/file next-path))
                               (Files/getLastModifiedTime
                                 (.toPath (io/file path))
                                 (make-array java.nio.file.LinkOption 0)))
    (Files/move (.toPath (io/file next-path))
                (.toPath (io/file path))
                (into-array CopyOption [StandardCopyOption/ATOMIC_MOVE
                                        StandardCopyOption/REPLACE_EXISTING]))))

(deftest cached-instance-follows-atomic-replacement
  (let [profile (assoc *profile* :idle-ms 60000)
        mapping (accept ["main" "teams"] :teams :team/id {})
        source  (duckdb/source mapping profile)
        query   '[:find ?id :in $s :where [$s _ :team/id ?id]]]
    (is (= #{[7] [8]} (d/q query source)))
    (replace-database!)
    (is (= #{[2]} (d/q query source)))))

(deftest replacement-preserves-active-snapshots
  (let [profile (jdbc/profile! transport/engine *profile*)
        path    (:path profile)
        mapping (accept ["main" "teams"] :teams :team/id {})
        source  (duckdb/source mapping profile)
        query   '[:find ?id :in $s :where [$s _ :team/id ?id]]
        conn    (jdbc/connect! transport/engine profile)]
    (try
      (replace-database!)
      (is (= :query-source/snapshot-lost (category #(d/q query source))))
      (is (= 1 (transport/cached-sessions path)))
      (with-open [stmt (.createStatement conn)
                  rs   (.executeQuery stmt "SELECT min(id) FROM teams")]
        (is (.next rs))
        (is (= 7 (.getLong rs 1))))
      (finally (jdbc/disconnect! transport/engine profile conn)))
    (is (nil? (transport/cached-sessions path)))
    (is (= #{[2]} (d/q query source)))))

(deftest reuses-one-read-only-instance-per-file
  (let [path     (.getAbsolutePath (io/file (:path *profile*)))
        accepted (orders)
        q        '[:find ?name :in $s :where [$s _ :order/title ?name]]
        writer   #(with-open [conn      (DriverManager/getConnection
                                          (str "jdbc:duckdb:" path))
                              statement (.createStatement conn)]
                    (.execute
                      statement
                      "UPDATE orders SET title = 'written' WHERE id = 1"))]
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
    (is (= #{["written"] ["Grace"]}
           (d/q q (duckdb/source accepted (assoc *profile* :idle-ms 0)))))
    (is (nil? (transport/cached-sessions path)))
    (let [profile    (jdbc/profile! transport/engine *profile*)
          connection (jdbc/connect! transport/engine profile)]
      (duckdb/release! *profile*)
      (is (= 1 (transport/cached-sessions path)))
      (jdbc/disconnect! transport/engine profile connection)
      (is (nil? (transport/cached-sessions path))))
    (is (= :query-source/invalid
           (category #(duckdb/source accepted
                                     (assoc *profile* :idle-ms -1)))))))

(defn- steps
  [q source & args]
  (mapcat :steps (:regions (apply d/explain {:run? true} q source args))))

(defn- read-rows
  [q source & args]
  (reduce +
          (map #(get-in % [:metrics :read-rows])
               (:cursors (apply d/explain {:run? true} q source args)))))

(deftest fuses-patterns-and-pushes-predicates
  (sql!
    (str "CREATE TABLE words (id BIGINT PRIMARY KEY, w VARCHAR COLLATE NOCASE, "
         "n BIGINT, x DOUBLE)")
    (str "INSERT INTO words VALUES (1, 'apple', 1, 0.5), (2, 'Banana', 2, "
         "1.5), (3, 'cherry', NULL, 2.5),\n"
         "                                  (4, 'APPLE pie', 4, 3.5), (5, "
         "'éclair', 5, 4.5), (6, 'b', 6, 'NaN')"))
  (let [source (duckdb/source (accept ["main" "words"]
                                      :test/words
                                      :word/id
                                      {:word/w "w" :word/n "n" :word/x "x"})
                              *profile*)
        q      (fn [predicate]
                 {:find '[?w]
                  :in '[$s]
                  :where [['$s '?e :word/w '?w] ['$s '?e :word/n '?n]
                          ['$s '?e :word/x '?x] [predicate]]})
        words  #(set (map first (d/q (q %) source)))
        ;; A find without the entity runs as one DISTINCT statement; with
        ;; it, the query runs as fact access, the path these plans check.
        facts  #(assoc (q %) :find '[?e ?w])]
    (is (= [#{0 1 2}] (map :covers (steps (facts '(> ?n 0)) source))))
    (is (= #{"apple" "Banana" "APPLE pie" "éclair" "b"} (words '(> ?n 0)))
        "a null attribute removes its row")
    (is (= #{"APPLE pie" "éclair" "b"} (words '(> ?n 3))))
    (is (= 3 (read-rows (facts '(> ?n 3)) source)))
    (testing "NaN sorts above every double in DuckDB; core decides each row"
      (is (= #{"APPLE pie" "éclair"} (words '(> ?x 3.0))))
      (is (= #{"apple" "Banana"} (words '(< ?x 2.0))))
      (is (= #{"apple" "Banana" "b"} (words '(<= ?x 2.0)))
          "core's compare equates NaN with every number"))
    (testing "an ASCII cutoff uses binary order despite the column's collation"
      (is (= #{"apple" "Banana" "APPLE pie"} (words '(< ?w "b"))))
      (is (= 3 (read-rows (facts '(< ?w "b")) source))))
    (testing "LIKE follows a NOCASE collation, and core removes the extra rows"
      (is (= #{"apple"} (words '(like ?w "app%"))))
      (is (= 2 (read-rows (facts '(like ?w "app%")) source))))
    (is (= 6.0
           (get-in (first (steps '[:find ?e ?w :in $s
                                   :where [$s ?e :word/w ?w]]
                                 source))
                   [:estimate :rows])))))

(defn- delegated?
  [q & sources]
  (boolean (some #(= :relational-v1 (:policy %))
                 (:regions (apply d/explain {:run? false} q sources)))))

(deftest delegated-count-skips-optional-statistics
  (let [source (duckdb/source (orders) *profile*)
        query  '{:find [(count ?e) .]
                 :in [$s]
                 :where [[$s ?e :order/team ?team]]}
        capped #(assoc-in query [:query-source :limits :external-requests] %)]
    (is (delegated? query source))
    ;; Connect, validate columns and primary key, then execute the count.
    (is (= 3 (d/q (capped 4) source)))
    (is (= :query-source/limit (category #(d/q (capped 3) source))))))

(deftest aggregates-check-the-size-of-contributing-text
  (sql! "CREATE TABLE words (id BIGINT PRIMARY KEY, v VARCHAR, team INTEGER)"
        (str "INSERT INTO words VALUES (1, 'abc', 7), (2, 'xyz', 7), "
             "(3, 'abc', 8), (4, 'é', 8), (5, 'é', 8), (6, NULL, 9)"))
  (let [mapping (accept ["main" "words"] :test/words :word/id
                        {:word/v "v" :word/team "team"})
        profile (assoc *profile* :max-row-bytes 2)
        source  (duckdb/source mapping profile)
        facts   (sql/source (dissoc transport/engine :relational)
                            mapping profile)
        normal  (duckdb/source mapping *profile*)
        query   '{:find [(count ?v)] :in [$s]
                  :where [[$s ?e :word/v ?v]]}
        by-team (update query :where conj '[$s ?e :word/team ?t])]
    (doseq [[q expected]
            [[query #{[3]}]
             [(assoc query :find '[(count ?e)]) #{[5]}]
             [(assoc by-team :find '[(count ?t)]) #{[2]}]
             [(assoc by-team :find '[(count ?t)] :with '[?v]) #{[4]}]
             [(assoc by-team :find '[?t (count-distinct ?v)]) #{[7 2] [8 2]}]
             ['[:find (count ?e) :in $s :where [$s ?e :word/v _]] #{[5]}]]]
      (is (delegated? q source))
      (is (= expected (set (d/q q normal))))
      (doseq [s [facts source]]
        (is (= :query-source/limit (category #(d/q q s))) (pr-str q))))
    (testing "only matching rows contribute and the limit is in UTF-8 bytes"
      (let [q    (update query :where conj '[(= ?v "é")])
            tiny (duckdb/source mapping (assoc profile :max-row-bytes 1))]
        (is (delegated? q source))
        (is (= #{[1]} (set (d/q q source))))
        (is (= :query-source/limit (category #(d/q q tiny))))))))

(deftest aggregates-check-text-keys-only-when-read
  (sql! "CREATE TABLE items (id VARCHAR PRIMARY KEY, n INTEGER)"
        "INSERT INTO items VALUES ('abc', 1)")
  (let [mapping (accept ["main" "items"] :test/items :item/id {:item/n "n"})
        profile (assoc *profile* :max-row-bytes 2)
        source  (duckdb/source mapping profile)
        facts   (sql/source (dissoc transport/engine :relational)
                            mapping profile)
        named   '[:find (count ?n) . :in $s :where [$s ?e :item/n ?n]]
        ignored '[:find (count ?n) . :in $s :where [$s _ :item/n ?n]]]
    (is (delegated? named source))
    (is (delegated? ignored source))
    (doseq [s [facts source]]
      (is (= :query-source/limit (category #(d/q named s))))
      (is (= 1 (d/q ignored s))))))

(deftest delegates-joins-and-aggregates-with-core-semantics
  (sql!
    (str "CREATE TABLE people (id BIGINT PRIMARY KEY, name VARCHAR COLLATE "
         "NOCASE, team BIGINT, age BIGINT,\n"
         "                              pay DECIMAL(10,2), score DOUBLE)")
    (str "INSERT INTO people VALUES (1, 'Ada', 7, 36, 12.50, 0.0), (2, 'ada', "
         "7, 36, 12.50, -0.0),\n"
         "                                   (3, 'Grace', 8, 45, 40.00, "
         "'NaN'), (4, 'éclair', 8, NULL, 6.25, 1.5),\n"
         "                                   (5, NULL, 9, 20, NULL, 2.5), (6, "
         "'Bob', 7, 0, 1.00, 'NaN')")
    "CREATE TABLE crews (id BIGINT PRIMARY KEY, label VARCHAR, lead BIGINT)"
    (str "INSERT INTO crews VALUES (7, 'Research', 1), (8, 'Operations', 3), "
         "(10, 'Empty', NULL)"))
  (let [people (accept ["main" "people"]
                       :test/people
                       :person/id
                       {:person/name "name"
                        :person/team "team"
                        :person/age "age"
                        :person/pay "pay"
                        :person/score "score"})
        crews  (accept ["main" "crews"]
                       :test/crews
                       :crew/id
                       {:crew/label "label" :crew/lead "lead"})
        p      (duckdb/source people *profile*)
        c      (duckdb/source crews *profile*)
        ;; The same engine without delegation answers through fact access.
        core   (dissoc transport/engine :relational)
        p0     (sql/source core people *profile*)
        c0     (sql/source core crews *profile*)
        same   (fn [q delegate?]
                 (let [args (if (some #{'$c} (flatten (seq q)))
                              [[p c] [p0 c0]]
                              [[p] [p0]])
                       [sources baseline] args]
                   (is (= (set (apply d/q q baseline))
                          (set (apply d/q q sources)))
                       (pr-str q))
                   (is (= delegate? (apply delegated? q sources)) (pr-str q))
                   (is (not (apply delegated? q baseline)))))]
    (testing "joins across tables of one file, and binary string equality"
      (same '[:find ?name ?label :in $p $c :where [$p ?e :person/name ?name]
              [$p ?e :person/team ?t]
              [$c ?crew :crew/id ?t] [$c ?crew :crew/label ?label]]
            true)
      (same '[:find ?a ?b :in $p :where [$p ?x :person/name ?n]
              [$p ?y :person/name ?n]
              [$p ?x :person/id ?a] [$p ?y :person/id ?b]]
            true)
      (same '[:find ?label ?name :in $p $c :where [$c ?crew :crew/lead ?l]
              [$p ?e :person/id ?l]
              [$p ?e :person/name ?name] [$c ?crew :crew/label ?label]]
            true))
    (testing "aggregates count distinct witnesses of find and with variables"
      (same '[:find ?t (count ?age) :in $p :where [$p ?e :person/team ?t]
              [$p ?e :person/age ?age]]
            true)
      (same '[:find ?t (count ?age) :with ?e :in $p :where
              [$p ?e :person/team ?t] [$p ?e :person/age ?age]]
            true)
      (same '[:find ?t (count-distinct ?n) :in $p :where [$p ?e :person/team ?t]
              [$p ?e :person/name ?n]]
            true)
      (same '[:find ?t (sum ?pay) (min ?pay) (max ?age) :with ?e :in $p
              :where [$p ?e :person/team ?t] [$p ?e :person/pay ?pay]
              [$p ?e :person/age ?age]]
            true)
      (same '[:find (sum ?age) :with ?e :in $p :where [$p ?e :person/age ?age]
              [(>= ?age 0)]]
            true)
      (same '[:find (count ?e) :in $p :where [$p ?e :person/team 99]] true)
      (same '[:find ?label (count ?e) :in $p $c :where [$p ?e :person/team ?t]
              [$c ?crew :crew/id ?t]
              [$c ?crew :crew/label ?label]]
            true))
    ;; Core keeps star queries without aggregates on its fused scan.
    (testing "predicates keep Datalevin's comparison and matching rules"
      (same '[:find ?n (count ?e) :in $p :where [$p ?e :person/name ?n]
              [$p ?e :person/team ?t] [(< ?n "b")]]
            true)
      (same '[:find ?n (count ?e) :in $p :where [$p ?e :person/name ?n]
              [$p ?e :person/team ?t] [(like ?n "a%")]]
            true)
      (same '[:find ?n (count ?e) :in $p :where [$p ?e :person/name ?n]
              [$p ?e :person/team ?t] [(not= ?n "Ada")]]
            true)
      (same '[:find ?n (count ?e) :in $p :where [$p ?e :person/name ?n]
              [$p ?e :person/team ?t] [(= ?n "ada")]]
            true)
      (same '[:find ?n (count ?e) :in $p :where [$p ?e :person/name ?n]
              [$p ?e :person/team ?t] [(in ?t [7 9])]]
            true)
      (same '[:find ?n (count ?e) :in $p :where [$p ?e :person/name ?n]
              [$p ?e :person/pay ?pay] [(> ?pay 10)]]
            true)
      (testing "NaN satisfies <= and >= under compare"
        (same '[:find ?n (count ?e) :in $p :where [$p ?e :person/name ?n]
                [$p ?e :person/score ?s] [(<= ?s 1.5)]]
              true)
        (same '[:find ?n (count ?e) :in $p :where [$p ?e :person/name ?n]
                [$p ?e :person/score ?s] [(> ?s 0)]]
              true)))
    (testing "floating values and unsupported operators stay in core"
      (same '[:find ?t (count ?s) :in $p :where [$p ?e :person/score ?s]
              [$p ?e :person/team ?t]]
            false)
      (same '[:find (count-distinct ?s) :in $p :where [$p ?e :person/score ?s]
              [$p ?e :person/team ?t]]
            false)
      (same '[:find ?n (count ?e) :in $p :where [$p ?e :person/name ?n]
              [$p ?e :person/score 0.0]]
            false)
      (same '[:find (sum ?age) :in $p :where [$p ?e :person/age ?age]
              [$p ?e :person/team ?t]]
            false)
      (same '[:find ?n (count ?e) :in $p :where [$p ?e :person/name ?n]
              [$p ?e :person/team ?t] [(< ?n "é")]]
            false))
    (testing "entity outputs decode to references"
      (let [[[e]] (vec (d/q '[:find ?e :in $p :where
                              [$p ?e :person/name "Grace"]
                              [$p ?e :person/team ?t]]
                            p))]
        (is (= [3] (ref/key-tuple e)))))
    (testing "oversized returned text fails rather than truncating"
      (let [small (duckdb/source people (assoc *profile* :max-row-bytes 2))]
        (is (= :query-source/limit
               (category #(d/q '[:find ?n ?t :in $p :where
                                 [$p ?e :person/name ?n]
                                 [$p ?e :person/team ?t]]
                               small))))))))

(deftest key-batches-return-each-row-once-per-exact-key
  ;; A NOCASE key matches 'ADA' to row 'ada' and a repeated key twice; the
  ;; semi-join returns the row once and only exact keys receive it. Filler
  ;; rows keep the table larger than the native keys, so the planner sends
  ;; key batches instead of scanning the table as a seed.
  (sql! "CREATE TABLE names (id VARCHAR COLLATE NOCASE PRIMARY KEY, v INTEGER)"
        "INSERT INTO names VALUES ('ada', 1), ('bob', 2), ('cy', 3)"
        (str "INSERT INTO names SELECT 'filler' || i, 0 "
             "FROM range(2000) AS generated(i)"))
  (let [source (duckdb/source
                 (accept ["main" "names"] :test/names :name/id {:name/v "v"})
                 *profile*)
        conn   (d/create-conn nil
                              {:want/name {:db/valueType :db.type/string}}
                              {:kv-opts {:inmemory? true}})
        q      '[:find ?w ?v :in $ $s :where [?w :want/name ?k]
                 [$s ?e :name/id ?k] [$s ?e :name/v ?v]]]
    (try
      (d/transact! conn
                   [{:db/id -1 :want/name "ada"} {:db/id -2 :want/name "ADA"}
                    {:db/id -3 :want/name "ada"} {:db/id -4 :want/name "bob"}])
      (let [ids    (into {}
                         (d/q '[:find ?n ?w :where [?w :want/name ?n]] @conn))
            result (d/q q @conn source)]
        (is (= 3 (count result)))
        (is (= #{1 2} (set (map second result))))
        (is (not-any? #(= (ids "ADA") (first %)) result))
        (is (some #(seq (:requires %)) (steps q @conn source))))
      (finally (d/close conn)))))

(deftest composite-key-batches-match-through-a-semi-join
  (sql!
    (str "CREATE TABLE pairs (a BIGINT, b VARCHAR COLLATE NOCASE, v INTEGER, "
         "PRIMARY KEY (a, b))")
    "INSERT INTO pairs VALUES (1, 'x', 10), (1, 'y', 11), (2, 'x', 20)")
  (let [condition (#'sql/key-condition transport/engine ["a" "b"] 4)
        keys      [[1 "x"] [1 "X"] [1 "x"] [2 "z"]]]
    (is (re-find #"IN \(SELECT \* FROM \(VALUES" condition))
    (with-open [conn      (DriverManager/getConnection (str "jdbc:duckdb:"
                                                            (:path *profile*)))
                statement (.prepareStatement conn
                                             (str "SELECT v FROM pairs WHERE "
                                                  condition))]
      (doseq [[i x] (map-indexed vector (into [] cat keys))]
        (.setObject statement (int (inc i)) x))
      (with-open [rs (.executeQuery statement)]
        ;; Each matching row once, despite the repeated and case-folded
        ;; keys.
        (is (= [10]
               (loop [out []]
                 (if (.next rs) (recur (conj out (.getInt rs 1))) out))))))))

(deftest wide-decimal-sums-stay-native-where-duckdb-could-overflow
  ;; DuckDB widens a decimal SUM to 38 digits and raises an error past them;
  ;; the native sum is exact. Narrow inputs cannot reach that bound.
  (sql! (str "CREATE TABLE ledger (id BIGINT PRIMARY KEY, wide DECIMAL(38,0), "
             "narrow DECIMAL(18,0))")
        (str "INSERT INTO ledger VALUES "
             "(1, 99999999999999999999999999999999999999, 1), "
             "(2, 1, 999999999999999999)"))
  (let [source (duckdb/source (accept ["main" "ledger"]
                                      :test/ledger
                                      :entry/id
                                      {:entry/wide "wide"
                                       :entry/narrow "narrow"})
                              *profile*)
        wide   '[:find (sum ?x) :with ?e :in $p :where [$p ?e :entry/wide ?x]]
        narrow '[:find (sum ?x) :with ?e :in $p :where
                 [$p ?e :entry/narrow ?x]]]
    (is (not (delegated? wide source)))
    (is (= #{[100000000000000000000000000000000000000M]}
           (set (d/q wide source))))
    (is (delegated? narrow source))
    (is (= #{[1000000000000000000M]} (set (d/q narrow source))))))

(deftest shared-numeric-aggregate-vectors
  (let [n (atom 0)]
    (numeric/check!
      (fn [kind inputs]
        (let [table (str "num_" (swap! n inc))]
          (sql! (str "CREATE TABLE " table " (id BIGINT PRIMARY KEY, x "
                     ({:double "DOUBLE" :float "FLOAT" :long "BIGINT"} kind)
                     ")"))
          (with-open [conn (DriverManager/getConnection
                             (str "jdbc:duckdb:" (:path *profile*)))]
            (numeric/insert! conn table inputs))
          (duckdb/source (accept ["main" table]
                                 (keyword "test" table)
                                 :num/id
                                 {:num/x "x"})
                         *profile*))))))

(deftest numeric-equivalence-delegates-by-value-not-representation
  ;; Predicate and pattern-constant equality follows Clojure numeric
  ;; equivalence: decimal scale and integral representation do not
  ;; matter. Bound variables keep strict query-key equality.
  (sql! "ALTER TABLE orders ADD COLUMN amount4 DECIMAL(18,4)"
        "UPDATE orders SET amount4 = amount")
  (let [accepted (accept ["main" "orders"]
                         :sales/orders
                         :order/id
                         {:order/team "team" :order/title "title"
                          :order/amount "amount"
                          :order/amount4 "amount4"})
        p        (duckdb/source accepted *profile*)
        ;; The same engine without delegation answers through fact access.
        core     (dissoc transport/engine :relational)
        p0       (sql/source core accepted *profile*)
        same     (fn [q delegate? & args]
                   (is (= (set (apply d/q q p0 args))
                          (set (apply d/q q p args)))
                       (pr-str q))
                   (is (= delegate? (apply delegated? q p args))
                       (pr-str q)))]
    (same '[:find ?amount (count ?e) :in $p
            :where [$p ?e :order/amount ?amount] [(= ?amount 12.5M)]]
          true)
    (same '[:find ?amount (count ?e) :in $p
            :where [$p ?e :order/amount ?amount] [(not= ?amount 12.5M)]]
          true)
    (same '[:find ?team (count ?e) :in $p
            :where [$p ?e :order/team ?team] [(= ?team 7N)]]
          true)
    (same '[:find ?team (count ?e) :in $p
            :where [$p ?e :order/team ?team] [(in ?team [7N])]]
          true)
    (same '[:find ?team (count ?e) :in $p
            :where [$p ?e :order/team ?team] [(not-in ?team [7N])]]
          true)
    (same '[:find (count ?e) :in $p
            :where [$p ?e :order/amount 12.5M]]
          true)
    (same '[:find (count ?e) :in $p :where [$p ?e :order/team 7N]]
          true)
    (same '[:find (count ?e) :in $p
            :where [$p ?e :order/amount ?a] [$p ?e :order/amount4 ?b]
            [(= ?a ?b)]]
          true)
    (testing "bound variables keep strict query-key equality"
      (same '[:find (count ?e) :in $p ?amount
              :where [$p ?e :order/amount ?amount]]
            true 12.5M)
      (same '[:find (count ?e) :in $p ?amount
              :where [$p ?e :order/amount ?amount]]
            true 12.50M))
    (testing "shared variables and cross-category constants stay strict"
      (same '[:find (count ?e) :in $p
              :where [$p ?e :order/amount ?x] [$p ?e :order/amount4 ?x]]
            false)
      (same '[:find (count ?e) :in $p
              :where [$p ?e :order/amount ?amount] [(= ?amount 12)]]
            false)
      (same '[:find (count ?e) :in $p
              :where [$p ?e :order/team ?team] [(= ?team 7.0M)]]
            false))))

(deftest decimal-precision-boundaries-delegate-safely
  ;; Equivalent literals bind at the column scale when the rescale is
  ;; exact, even past DuckDB's 38-digit decimal limit in the literal.
  ;; Cross-column comparisons whose common precision would exceed 38
  ;; digits decline instead of overflowing in DuckDB.
  (sql! (str "CREATE TABLE amounts (id BIGINT PRIMARY KEY, amount "
             "DECIMAL(18,2), big DECIMAL(38,4), whole DECIMAL(38,0))")
        (str "INSERT INTO amounts VALUES "
             "(1, 12.50, 40.0000, 40), "
             "(2, 6.25, 1.0000, "
             "99999999999999999999999999999999999999)"))
  (let [accepted (accept ["main" "amounts"]
                         :test/amounts
                         :amount/id
                         {:amount/amount "amount"
                          :amount/big "big"
                          :amount/whole "whole"})
        p        (duckdb/source accepted *profile*)
        ;; The same engine without delegation answers through fact access.
        core     (dissoc transport/engine :relational)
        p0       (sql/source core accepted *profile*)
        scale37  (.setScale 12.5M 37 java.math.RoundingMode/UNNECESSARY)
        same     (fn [q delegate?]
                   (is (= (set (d/q q p0)) (set (d/q q p))) (pr-str q))
                   (is (= delegate? (delegated? q p)) (pr-str q)))]
    (same {:find '[?a (count ?e)] :in '[$s]
           :where [['$s '?e :amount/amount '?a]
                   [(list '= '?a scale37)]]}
          true)
    (same {:find '[(count ?e)] :in '[$s]
           :where [['$s '?e :amount/amount scale37]]}
          true)
    (same {:find '[?a (count ?e)] :in '[$s]
           :where [['$s '?e :amount/amount '?a]
                   [(list '< '?a scale37)]]}
          true)
    (same {:find '[?a (count ?e)] :in '[$s]
           :where [['$s '?e :amount/amount '?a]
                   [(list '= '?a (java.math.BigDecimal.
                                   "1E+100000"))]]}
          false)
    (same {:find '[?a (count ?e)] :in '[$s]
           :where [['$s '?e :amount/amount '?a]
                   [(list '= '?a (java.math.BigDecimal.
                                   "1E-100000"))]]}
          false)
    (same '[:find (count ?e) :in $s :where [$s ?e :amount/big ?b]
            [$s ?e :amount/whole ?w] [(= ?b ?w)]]
          false)))

(deftest tiny-decimal-literals-decline-before-rescaling
  ;; 1E-100000 has digits far past scale 2: it declines without expanding
  ;; the value, which took about 8.5 MB.
  (let [rescale   (requiring-resolve
                    'datalevin.federation.sql.relational/decimal-param)
        bean      ^com.sun.management.ThreadMXBean
                  (java.lang.management.ManagementFactory/getThreadMXBean)
        thread    (.getId (Thread/currentThread))
        allocated #(.getThreadAllocatedBytes bean thread)
        declined? (fn [x s]
                    (try (rescale x s) false
                         (catch clojure.lang.ExceptionInfo _ true)))]
    (is (= 0.50M (rescale 0.5M 2)))
    (is (= 0.5M (rescale 0.50M 1)))
    (is (declined? 0.05M 1))
    (let [tiny   (java.math.BigDecimal. "1E-100000")
          before (allocated)]
      (is (declined? tiny 2))
      (is (< (- (allocated) before) (* 1024 1024))))))
