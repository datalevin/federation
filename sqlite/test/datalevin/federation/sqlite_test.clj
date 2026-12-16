(ns datalevin.federation.sqlite-test
  (:require
   [clojure.java.io :as io]
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
   [datalevin.federation.entity-ref :as ref]
   [datalevin.federation.numeric-aggregates :as numeric]
   [datalevin.federation.sql :as sql]
   [datalevin.federation.sql.jdbc :as jdbc]
   [datalevin.federation.sqlite :as sqlite]
   [datalevin.federation.sqlite.jdbc :as transport]
   [datalevin.util :as u])
  (:import
   [java.sql DriverManager SQLException]
   [org.sqlite SQLiteConnection SQLiteLimits]))

(require '[datalevin.query.source :as spi]
         '[datalevin.query.source.batch :as batch]
         '[datalevin.query.source.contract :as contract]
         '[datalevin.query.source.control :as control])

(def ^:dynamic *profile* nil)
(def ^:dynamic *source-id* nil)

(defn- sql!
  [& statements]
  (with-open [conn      (DriverManager/getConnection (str "jdbc:sqlite:"
                                                          (:path *profile*)))
              statement (.createStatement conn)]
    (doseq [sql statements] (.execute statement ^String sql))))

(use-fixtures
  :each
  (fn [f]
    (Class/forName "org.sqlite.JDBC")
    (let [dir (u/tmp-dir (str "federation-sqlite-" (random-uuid)))]
      (.mkdirs (io/file dir))
      (binding [*profile*   {:path (str dir "/federation data.sqlite")
                             :compute-context-id :test/sqlite}
                *source-id* (random-uuid)]
        (try
          (sql!
            (str "CREATE TABLE orders (id INTEGER PRIMARY KEY, team INT, title "
                 "TEXT, amount REAL, payload BLOB)")
            (str "INSERT INTO orders VALUES (1, 7, 'Ada', 12.5, X'00FF'), (2, "
                 "8, 'Grace', 40, NULL), (3, 7, NULL, 6.25, NULL)")
            "CREATE TABLE teams (id INTEGER PRIMARY KEY, name TEXT)"
            "INSERT INTO teams VALUES (7, 'Research'), (8, 'Operations')")
          (f)
          (finally (u/delete-files dir)))))))

(defn- accept
  [table name id attributes]
  (sqlite/accept-mapping (sqlite/discover *profile* ["main" table])
                         {:source-instance-id *source-id*
                          :relation-id name
                          :identity-attribute id
                          :attributes attributes}))

(defn- orders
  []
  (accept "orders" :sales/orders
          :order/id {:order/team "team"
                     :order/title "title"
                     :order/amount "amount"
                     :order/payload "payload"}))

(defn- category
  [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (:error (ex-data e)))))

(deftest reads-ordinary-tables-and-matches-native-keys
  (let [source (sqlite/source (orders) *profile*)
        q      '[:find ?title ?amount :in $orders ?id :where
                 [$orders ?e :order/id ?id] [$orders ?e :order/title ?title]
                 [$orders ?e :order/amount ?amount]]
        conn   (d/create-conn nil
                              {:choice/id {:db/valueType :db.type/long}}
                              {:kv-opts {:inmemory? true}})]
    (try (is (= #{["Ada" 12.5]} (d/q q source 1)))
         (is (= #{["Grace" 40.0]} (d/q q source 2)))
         (is (empty? (d/q q source 3)))
         (is (= 1
                (get-in (d/explain {:run? true} q source 1)
                        [:cursors 0 :metrics :read-rows])))
         (is (= [0 -1]
                (vec (d/q '[:find ?value . :in $s :where
                            [$s _ :order/payload ?value]]
                          source))))
         (d/transact! conn
                      [{:choice/id 1 :choice/label "include"}
                       {:choice/id 8 :choice/label "absent"}])
         (is (= #{["Ada" "include"]}
                (d/q '[:find ?title ?label :in $ $orders :where
                       [?choice :choice/id ?id] [?choice :choice/label ?label]
                       [$orders ?order :order/id ?id]
                       [$orders ?order :order/title ?title]]
                     @conn
                     source)))
         (finally (d/close conn)))))

(deftest grouped-tables-and-read-only-connection
  (let [order-source (sqlite/source (orders) *profile*)
        team-source  (sqlite/source (accept "teams" :sales/teams
                                            :team/id {:team/name "name"})
                                    *profile*)]
    (is (= #{["Ada" "Research"] ["Grace" "Operations"]}
           (d/q '[:find ?title ?team-name :in $orders $teams :where
                  [$orders ?order :order/title ?title]
                  [$orders ?order :order/team ?key]
                  [$teams ?team :team/id ?key]
                  [$teams ?team :team/name ?team-name]]
                order-source
                team-source)))
    (with-open [conn      (jdbc/connect! transport/engine
                                         (jdbc/profile! transport/engine
                                                        *profile*))
                statement (.createStatement conn)]
      (is (.isReadOnly conn))
      (is (thrown? SQLException
                   (.execute statement
                             "CREATE TABLE forbidden (id INTEGER)"))))))

(deftest strict-composite-keys-preserve-exact-equality
  (sql!
    (str "CREATE TABLE \"odd\"\"name\" (tenant TEXT COLLATE NOCASE, \"row id\" "
         "INTEGER, title TEXT,\n"
         "         PRIMARY KEY (tenant, \"row id\")) STRICT")
    "INSERT INTO \"odd\"\"name\" VALUES ('a', 1, 'first'), ('b', 1, 'second')")
  (let [source    (sqlite/source (accept "odd\"name" :test/odd
                                         :odd/key {:odd/title "title"})
                                 *profile*)
        q         '[:find ?e ?title :in $s ?key :where [$s ?e :odd/key ?key]
                    [$s ?e :odd/title ?title]]
        [e title] (first (d/q q source ["a" 1]))]
    (is (= ["a" 1] (ref/key-tuple e)))
    (is (= "first" title))
    (is (empty? (d/q q source ["A" 1])))
    (is (= #{["first"]}
           (d/q '[:find ?title :in $s ?e :where [$s ?e :odd/title ?title]]
                source
                e)))))

(deftest sqlite-primary-key-constraints-and-storage-classes
  (sql!
    "CREATE TABLE nullable (id TEXT PRIMARY KEY)"
    "CREATE TABLE descending (id INTEGER PRIMARY KEY DESC)"
    (str "CREATE TABLE dyn (id INTEGER NOT NULL, kind TEXT NOT NULL, PRIMARY "
         "KEY (id, kind)) WITHOUT ROWID")
    "INSERT INTO dyn VALUES (1, 'ok')")
  (is (= :query-source/invalid
         (category #(accept "nullable" :test/nullable :item/key {}))))
  (is (= :query-source/invalid
         (category #(accept "descending" :test/descending :item/key {}))))
  (let [source (sqlite/source (accept "dyn" :test/dyn :item/key {}) *profile*)
        q      '[:find ?e :in $s ?key :where [$s ?e :item/key ?key]]]
    (is (= 1 (count (d/q q source [1 "ok"]))))
    (sql! "INSERT INTO dyn VALUES ('wrong class', 'bad')")
    ;; A lookup never selects the mistyped key; a scan that reads it fails.
    (is (= 1 (count (d/q q source [1 "ok"]))))
    (is (= :query-source/invalid
           (category #(d/q '[:find ?key :in $s :where [$s _ :item/key ?key]]
                           source))))))

(deftest detects-schema-drift-and-bounds-dynamic-values
  (let [accepted    (orders)
        source      (sqlite/source accepted (assoc *profile* :max-row-bytes 8))
        title-query '[:find ?name :in $s :where [$s _ :order/title ?name]]]
    (sql! "ALTER TABLE orders ADD COLUMN ignored TEXT")
    (is (= #{["Ada"] ["Grace"]} (d/q title-query source)))
    (sql! "UPDATE orders SET title = X'41' WHERE id = 1")
    (is (= :query-source/invalid (category #(d/q title-query source))))
    (sql! "UPDATE orders SET title = 'larger than 8 bytes' WHERE id = 1")
    (is (= :query-source/limit (category #(d/q title-query source))))
    (sql! "UPDATE orders SET title = 'ok' WHERE id = 1")
    (is (= #{["ok"] ["Grace"]} (d/q title-query source)))
    (sql! "ALTER TABLE orders RENAME COLUMN title TO renamed")
    (is (= :query-source/stale-definition
           (category #(d/q title-query source))))))

(deftest reads-text-in-the-database-encoding
  (let [dir (.getParentFile (io/file (:path *profile*)))]
    (binding [*profile*
              (assoc *profile* :path (.getPath (io/file dir "utf16.sqlite")))]
      (sql!
        "PRAGMA encoding='UTF-16le'"
        "CREATE TABLE unicode (id TEXT PRIMARY KEY, title TEXT) STRICT"
        (str "INSERT INTO unicode VALUES ('猫🙂' || char(0) || 'key', '猫🙂' || "
             "char(0) || 'end')"))
      (let [accepted (accept "unicode" :test/unicode
                             :unicode/id {:unicode/title "title"})
            source   (sqlite/source accepted *profile*)]
        (is (= "UTF-16LE" (get-in accepted [:requirements :encoding])))
        (is (= #{["猫🙂\u0000end"]}
               (d/q '[:find ?title :in $s ?key :where
                      [$s ?e :unicode/id ?key] [$s ?e :unicode/title ?title]]
                    source
                    "猫🙂\u0000key")))))))

(deftest blob-keys-compare-by-content
  (sql!
    "CREATE TABLE objects (id BLOB PRIMARY KEY, title TEXT) STRICT"
    "INSERT INTO objects VALUES (X'FF0001', 'first'), (X'FF0002', 'second')")
  (let [source (sqlite/source (accept "objects" :test/objects
                                      :object/id {:object/title "title"})
                              *profile*)
        q      '[:find ?title :in $s ?id :where [$s ?e :object/id ?id]
                 [$s ?e :object/title ?title]]]
    (is (= #{["first"]} (d/q q source (byte-array [-1 0 1]))))
    (is (empty? (d/q q source (byte-array [-1 0 9]))))))

(deftest read-transaction-pins-a-wal-snapshot
  (sql! "PRAGMA journal_mode = WAL")
  (let [query "SELECT title FROM orders WHERE id = 1"
        title (fn [^java.sql.Statement statement]
                (with-open [rows (.executeQuery statement query)]
                  (.next rows)
                  (.getString rows 1)))]
    (with-open [conn      (jdbc/connect! transport/engine
                                         (jdbc/profile! transport/engine
                                                        *profile*))
                statement (.createStatement conn)]
      (is (= "Ada" (title statement)))
      (sql! "UPDATE orders SET title = 'updated' WHERE id = 1")
      (is (= "Ada" (title statement))))
    (is (= #{["updated"] ["Grace"]}
           (d/q '[:find ?title :in $s :where [$s _ :order/title ?title]]
                (sqlite/source (orders) *profile*))))))

(deftest batches-dependent-lookups-within-the-request-budget
  (sql!
    "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)"
    (str "WITH RECURSIVE g(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM g WHERE "
         "i < 1999)\n"
         "         INSERT INTO items SELECT i, 'item' || i FROM g"))
  (let [source (sqlite/source (accept "items" :test/items
                                      :item/id {:item/label "label"})
                              *profile*)
        conn   (d/create-conn nil
                              {:pick/id {:db/valueType :db.type/long}}
                              {:kv-opts {:inmemory? true}})
        q      '[:find ?label :in $ $s :where
                 [?p :pick/id ?id] [$s ?e :item/id ?id]
                 [$s ?e :item/label ?label]]]
    (try
      ;; 1500 native keys need far fewer than the default 1024 requests.
      (d/transact! conn (mapv #(hash-map :pick/id (* 2 %)) (range 1500)))
      (is (= (set (for [i (range 0 2000 2)] [(str "item" i)]))
             (d/q q @conn source)))
      (let [cursors (:cursors (d/explain {:run? true} q @conn source))]
        (is (< (reduce +
                       (map #(get-in % [:metrics :external-requests]) cursors))
               64)))
      (finally (d/close conn)))))

(deftest batched-lookups-route-rows-by-exact-key
  (sql!
    "CREATE TABLE tenants (tenant TEXT COLLATE NOCASE, n INTEGER, title TEXT,
         PRIMARY KEY (tenant, n)) STRICT"
    "INSERT INTO tenants VALUES ('a', 1, 'first'), ('b', 1, 'second')"
    (str "CREATE TABLE tags (tag TEXT COLLATE NOCASE PRIMARY KEY NOT NULL, "
         "title TEXT) STRICT")
    "INSERT INTO tags VALUES ('x', 'lower')")
  (let [tenants (sqlite/source (accept "tenants" :test/tenants
                                       :tenant/key {:tenant/title "title"})
                               *profile*)
        tags    (sqlite/source (accept "tags" :test/tags
                                       :tag/id {:tag/title "title"})
                               *profile*)
        conn    (d/create-conn nil
                               {:want/key {:db/valueType :db.type/tuple
                                           :db/tupleTypes [:db.type/string
                                                           :db.type/long]}
                                :want/tag {:db/valueType :db.type/string}}
                               {:kv-opts {:inmemory? true}})]
    (try (d/transact! conn
                      [{:want/key ["a" 1] :want/tag "x"}
                       {:want/key ["A" 1] :want/tag "X"}
                       {:want/key ["b" 1] :want/tag "y"}])
         (is (= #{[["a" 1] "first"] [["b" 1] "second"]}
                (d/q '[:find ?key ?title :in $ $s :where
                       [?w :want/key ?key] [$s ?e :tenant/key ?key]
                       [$s ?e :tenant/title ?title]]
                     @conn
                     tenants)))
         (is (= #{["x" "lower"]}
                (d/q '[:find ?tag ?title :in $ $s :where
                       [?w :want/tag ?tag] [$s ?e :tag/id ?tag]
                       [$s ?e :tag/title ?title]]
                     @conn
                     tags)))
         (finally (d/close conn)))))

(deftest pushes-known-values-into-sql
  (sql!
    (str "CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT COLLATE "
         "NOCASE, score REAL, tag BLOB)")
    (str "WITH RECURSIVE g(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM g WHERE "
         "i < 999)\n"
         "         INSERT INTO people SELECT i, 'p' || i, i * 0.5, CAST(i AS "
         "TEXT) FROM g")
    "UPDATE people SET name = 'Ada', tag = X'00FF' WHERE id = 7"
    "CREATE INDEX people_name ON people (name)")
  (let [source    (sqlite/source (accept "people" :test/people
                                         :person/id {:person/name "name"
                                                     :person/score "score"
                                                     :person/tag "tag"})
                                 *profile*)
        read-rows #(reduce +
                           (map (fn [c] (get-in c [:metrics :read-rows]))
                                (:cursors (d/explain {:run? true} % source))))]
    (is (= #{[7]}
           (d/q '[:find ?id :in $s :where [$s ?e :person/name "Ada"]
                  [$s ?e :person/id ?id]]
                source)))
    ;; NOCASE selects "Ada" for "ADA"; Datalevin equality still rejects it.
    (is (empty? (d/q '[:find ?e :in $s :where [$s ?e :person/name "ADA"]]
                     source)))
    (is (= 1 (read-rows '[:find ?e :in $s :where [$s ?e :person/name "ADA"]])))
    (is (= #{[3]}
           (d/q '[:find ?id :in $s ?v :where [$s ?e :person/score ?v]
                  [$s ?e :person/id ?id]]
                source
                1.5)))
    (is (= 1 (read-rows '[:find ?e :in $s :where [$s ?e :person/score 1.5]])))
    (is (= #{[7]}
           (d/q '[:find ?id :in $s ?t :where [$s ?e :person/tag ?t]
                  [$s ?e :person/id ?id]]
                source
                (byte-array [0 -1]))))
    ;; A constant of another type cannot match and is not pushed down.
    (is (empty? (d/q '[:find ?e :in $s :where [$s ?e :person/score 1]]
                     source)))))

(deftest batched-lookups-observe-cancellation
  (sql!
    "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)"
    (str "WITH RECURSIVE g(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM g WHERE "
         "i < 99)\n"
         "         INSERT INTO items SELECT i, 'item' || i FROM g"))
  (let [source  (sqlite/source (accept "items" :test/items
                                       :item/id {:item/label "label"})
                               *profile*)
        info    (spi/-source-info source)
        ctl     (control/create {:limits {}})
        common  {:control ctl
                 :limits (control/limits ctl)
                 :query-id (random-uuid)
                 :authorization {:principal-id :test}
                 :spi-version 2
                 :features #{}
                 :consistency :snapshot
                 :source-descriptors [info]
                 :region-id 0
                 :scope-id (get-in info [:scope :id])}
        session (spi/-open-session source common)
        input   {:variable '?id :type :long :nullable? false}]
    (try
      (let [alternative (->> (spi/-plan-source
                               source
                               session
                               (merge common
                                      {:source-descriptor info
                                       :source-symbol '$s
                                       :bindings {}
                                       :available-inputs [input]
                                       :clauses [{:id 0
                                                  :kind :pattern
                                                  :terms [[:var '?e]
                                                          [:const :item/id]
                                                          [:var '?id]]}]}))
                             :alternatives
                             (filter #(seq (:requires %)))
                             first)
            cursor      (spi/-open-cursor session
                                          (assoc
                                            (contract/cursor-request
                                              common
                                              '$s
                                              (:definition-fingerprint info)
                                              alternative)
                                            :bindings
                                            (mapv #(hash-map :binding-id %
                                                             :values [(* 2 %)])
                                                  (range 64))))
            fetch!      #(let [request {:control ctl
                                        :max-rows 8
                                        :max-bytes 1048576}
                               b       (spi/-next-batch! cursor request)]
                           (batch/accept! {:control ctl}
                                          (:columns alternative)
                                          true
                                          request
                                          b
                                          identity))
            first-batch (fetch!)]
        (is (= 8 (:row-count first-batch)))
        (is (= (range 8) (:binding-ids first-batch)))
        (when-let [token (:reservation first-batch)] (spi/release! token))
        (spi/-cancel-session! session
                              {:error :query-source/cancelled :phase :fetch})
        (control/cancel! ctl {:error :query-source/cancelled :phase :fetch})
        (is (= :query-source/cancelled (category fetch!))))
      (finally (spi/-close-session! session)
               (control/close! ctl)
               (is (every? zero?
                           (vals (dissoc (control/usage ctl)
                                   :external-requests))))))))

(defn- steps
  [q source & args]
  (mapcat :steps (:regions (apply d/explain {:run? true} q source args))))

(defn- read-rows
  [q source & args]
  (reduce +
          (map #(get-in % [:metrics :read-rows])
               (:cursors (apply d/explain {:run? true} q source args)))))

(deftest repeated-identity-clauses-plan-distinct-lookups
  (let [source (sqlite/source (orders) *profile*)
        q      '[:find ?title :in $s ?x ?y :where
                 [$s ?e :order/id ?x] [$s ?e :order/id ?y]
                 [$s ?e :order/title ?title]]]
    (is (= #{"Ada"} (set (map first (d/q q source 1 1)))))
    (is (empty? (d/q q source 1 2)))))

(deftest fuses-patterns-on-one-entity
  (sql!
    (str "CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT, nick TEXT, "
         "age INT, team INT)")
    (str "INSERT INTO people VALUES (1, 'Ada', 'ada', 36, 7), (2, 'Grace', "
         "'Grace', NULL, 8),\n"
         "                                   (3, NULL, 'x', 40, 7), (4, "
         "'Edsger', 'Edsger', 72, NULL)"))
  (let [source (sqlite/source (accept "people" :test/people
                                      :person/id {:person/name "name"
                                                  :person/nick "nick"
                                                  :person/age "age"
                                                  :person/team "team"})
                              *profile*)
        two    '[:find ?n ?a :in $s :where [$s ?e :person/name ?n]
                 [$s ?e :person/age ?a]]
        conn   (d/create-conn nil
                              {:pick/id {:db/valueType :db.type/long}}
                              {:kv-opts {:inmemory? true}})]
    (try (is (= #{["Ada" 36] ["Edsger" 72]} (d/q two source)))
         (is (= [#{0 1}] (map :covers (steps two source))))
         (is (= 2 (read-rows two source))
             "SQL enforces every attribute's existence")
         (is (= #{["Ada"] ["Edsger"]}
                (d/q '[:find ?n :in $s :where [$s ?e :person/name ?n]
                       [$s ?e :person/age _]]
                     source)))
         (is (= #{["Grace"] ["Edsger"]}
                (d/q '[:find ?n :in $s :where [$s ?e :person/name ?n]
                       [$s ?e :person/nick ?n]]
                     source))
             "a shared value variable joins exactly")
         (is (= #{[1 "Ada" "Ada"] [2 "Grace" "Grace"] [4 "Edsger" "Edsger"]}
                (d/q '[:find ?id ?a ?b :in $s :where
                       [$s ?e :person/id ?id] [$s ?e :person/name ?a]
                       [$s ?e :person/name ?b]]
                     source)))
         (is (= #{["Ada"]}
                (d/q '[:find ?n :in $s :where [$s ?e :person/team 7]
                       [$s ?e :person/name ?n]]
                     source)))
         (testing "distinct entity variables and `_` entities are not fused"
           (is (= #{["Ada" "ada"] ["Ada" "x"] ["Grace" "Grace"]}
                  (d/q '[:find ?n ?k :in $s :where [$s ?a :person/team ?t]
                         [$s ?a :person/name ?n]
                         [$s ?b :person/team ?t] [$s ?b :person/nick ?k]]
                       source)))
           (is (= 9
                  (count (d/q '[:find ?n ?a :in $s :where [$s _ :person/name ?n]
                                [$s _ :person/age ?a]]
                              source)))))
         (testing "dependent lookups fetch every fused attribute"
           (d/transact! conn [{:pick/id 1} {:pick/id 2} {:pick/id 4}])
           (let [q '[:find ?n ?a :in $ $s :where [?p :pick/id ?id]
                     [$s ?e :person/id ?id] [$s ?e :person/name ?n]
                     [$s ?e :person/age ?a]]]
             (is (= #{["Ada" 36] ["Edsger" 72]} (d/q q @conn source)))
             (is (some #(= 3 (count (:covers %))) (steps q @conn source)))))
         (finally (d/close conn)))))

(deftest pushes-predicates-as-superset-filters
  (sql!
    (str "CREATE TABLE words (id INTEGER PRIMARY KEY, w TEXT COLLATE NOCASE, n "
         "INT, x REAL)")
    (str "INSERT INTO words VALUES (1, 'apple', 1, 0.5), (2, 'Banana', 2, "
         "1.5), (3, 'cherry', 3, 2.5),\n"
         "                                  (4, 'APPLE pie', 4, 3.5), (5, "
         "'éclair', 5, 4.5), (6, 'b', 6, -1.0)"))
  (let [source (sqlite/source (accept "words" :test/words
                                      :word/id
                                      {:word/w "w" :word/n "n" :word/x "x"})
                              *profile*)
        words  (fn [predicate]
                 (set (map first
                           (d/q {:find '[?w]
                                 :in '[$s]
                                 :where [['$s '?e :word/w '?w]
                                         ['$s '?e :word/n '?n]
                                         ['$s '?e :word/x '?x] [predicate]]}
                                source))))
        pushed (fn [predicate]
                 (let [q {:find '[?w]
                          :in '[$s]
                          :where [['$s '?e :word/w '?w] ['$s '?e :word/n '?n]
                                  ['$s '?e :word/x '?x] [predicate]]}]
                   [(mapcat :prefilters (steps q source))
                    (read-rows q source)]))]
    (is (= #{"APPLE pie" "éclair" "b"} (words '(> ?n 3))))
    (is (= [1 3] (update (pushed '(> ?n 3)) 0 count)))
    (is (= #{"APPLE pie" "éclair" "b"} (words '(< 3 ?n))))
    (is (= 3 (second (pushed '(< 3 ?n)))))
    (is (= #{"cherry" "APPLE pie" "éclair"} (words '(>= ?x 2.5))))
    (testing "an ASCII cutoff uses binary order despite the column's collation"
      (is (= #{"apple" "Banana" "APPLE pie"} (words '(< ?w "b"))))
      (is (= 3 (second (pushed '(< ?w "b"))))))
    (testing "a non-ASCII cutoff stays in core"
      (is (= #{"apple" "Banana" "cherry" "APPLE pie" "b"} (words '(< ?w "é"))))
      (is (= [[] 6] (pushed '(< ?w "é")))))
    (testing "SQLite LIKE ignores case, so core removes its extra rows"
      (is (= #{"apple"} (words '(like ?w "app%"))))
      (is (= 2 (second (pushed '(like ?w "app%"))))))))

(deftest like-prefilters-respect-sqlite-pattern-bytes
  (sql! "INSERT INTO orders (id, title) VALUES (4, 'éclair')")
  (let [source (sqlite/source (orders) *profile*)
        wild   (.repeat "%" 50000)
        all    #{["Ada"] ["Grace"] ["éclair"]}]
    (doseq [[pattern pushed? expected]
            [[wild true all]
             [(str wild "%") false all]
             [(str wild "!") true all]
             [(str "é" (.repeat "%" 49998)) true #{["éclair"]}]
             [(str "é" (.repeat "%" 49999)) false #{["éclair"]}]]]
      (let [q {:find  '[?title]
               :in    '[$s]
               :where [['$s '?e :order/title '?title]
                       [(list 'like '?title pattern)]]}]
        (is (= pushed? (boolean (some (comp seq :prefilters)
                                      (steps q source)))))
        (is (= expected (d/q q source)))))))

(deftest like-prefilters-honor-a-lower-connection-limit
  (let [connect! (:connect! transport/engine)
        engine   (assoc transport/engine :connect!
                        (fn [profile]
                          (doto ^SQLiteConnection (connect! profile)
                            (.setLimit
                              SQLiteLimits/SQLITE_LIMIT_LIKE_PATTERN_LENGTH
                              3))))
        source   (sql/source engine (orders) *profile*)
        query    '[:find ?title :in $s :where [$s ?e :order/title ?title]
                   [(like ?title "Ada%")]]]
    (is (empty? (mapcat :prefilters (steps query source))))
    (is (= #{["Ada"]} (d/q query source)))))

(deftest like-prefilters-keep-reversed-and-nul-matches
  ;; (like "Ada" ?pat) is not reversible by swapping the operator: the
  ;; constant is the subject and the column holds patterns, so no
  ;; prefilter may be pushed for it. SQLite's LIKE also stops at an
  ;; embedded NUL where core's matcher continues, so NUL rows pass
  ;; through to the residual.
  (sql! (str "CREATE TABLE titles (id INTEGER PRIMARY KEY, title TEXT)")
        (str "INSERT INTO titles VALUES (1, 'Ada'), (2, 'xyz'), "
             "(3, 'Ada' || char(0) || 'xyz')")
        "CREATE TABLE patterns (id INTEGER PRIMARY KEY, pat TEXT)"
        "INSERT INTO patterns VALUES (1, 'A%'), (2, 'B%'), (3, 'Ada')")
  (let [titles   (sqlite/source (accept "titles" :test/titles
                                        :t/id {:t/title "title"})
                                *profile*)
        patterns (sqlite/source (accept "patterns" :test/patterns
                                        :p/id {:p/pat "pat"})
                                *profile*)]
    (is (= #{"Ada" "A%"}
           (set (map first (d/q '[:find ?pat :in $s :where
                                  [$s ?e :p/pat ?pat] [(like "Ada" ?pat)]]
                                patterns)))))
    (is (= #{"xyz" "Ada\u0000xyz"}
           (set (map first (d/q '[:find ?title :in $s :where
                                  [$s ?e :t/title ?title]
                                  [(like ?title "%xyz")]]
                                titles))))
        "rows holding a NUL reach the core residual")
    (is (= #{"Ada" "Ada\u0000xyz"}
           (set (map first (d/q '[:find ?title :in $s :where
                                  [$s ?e :t/title ?title]
                                  [(like ?title "Ada%")]]
                                titles)))))))

(deftest estimates-come-from-the-table-row-count
  (let [source   (sqlite/source (orders) *profile*)
        scan     '[:find ?t :in $s :where [$s ?e :order/title ?t]]
        estimate (fn [q & args]
                   (:estimate (first (apply steps q source args))))]
    (is (= 3.0 (:rows (estimate scan))))
    (is (= 1.0
           (:rows (estimate '[:find ?t :in $s ?id :where [$s ?e :order/id ?id]
                              [$s ?e :order/title ?t]]
                            1))))
    (sql! "INSERT INTO orders (id, title) VALUES (4, 'Edsger'), (5, 'Barbara')")
    (is (= 5.0 (:rows (estimate scan))) "a changed file is counted again")))

(deftest shared-numeric-aggregate-vectors
  ;; SQLite stores NaN as NULL and -0.0 as 0, so those inputs cannot reach
  ;; the reducer. The SQLite engine delegates no relational work.
  (let [n (atom 0)]
    (numeric/check!
      (fn [kind inputs]
        (let [table (str "num_" (swap! n inc))]
          (sql! (str "CREATE TABLE " table " (id INTEGER PRIMARY KEY, x "
                     (if (= :long kind) "INTEGER" "REAL")
                     ")"))
          (with-open [conn (DriverManager/getConnection
                             (str "jdbc:sqlite:" (:path *profile*)))]
            (numeric/insert! conn table inputs))
          (sqlite/source (accept table (keyword "test" table) :num/id
                                 {:num/x "x"})
                         *profile*)))
      :storable? #(not (or (Double/isNaN (double %))
                           (= (Double/doubleToRawLongBits (double %))
                              (Double/doubleToRawLongBits -0.0))))
      :delegates? false)))
