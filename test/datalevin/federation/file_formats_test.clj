(ns datalevin.federation.file-formats-test
  (:require
   [clojure.java.io :as io]
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
   [datalevin.federation.csv :as csv]
   [datalevin.federation.file :as file]
   [datalevin.federation.jsonl :as jsonl]
   [datalevin.util :as u]))

(def ^:dynamic *dir* nil)

(use-fixtures :each
              (fn [f]
                (binding [*dir* (u/tmp-dir (str "federation-formats-"
                                                (random-uuid)))]
                  (.mkdirs (io/file *dir* "spools"))
                  (try (f) (finally (u/delete-files *dir*))))))

(defn- path [name] (.getPath (io/file *dir* name)))

(defn- profile
  [filename]
  {:path filename
   :compute-context-id :test/file-formats
   :spool-directory (path "spools")})

(defn- attr
  [type expression]
  {:type type
   :extraction {:shape :value :expression expression}
   :cardinality :one
   :null :absent
   :conversion {:version 1}})

(defn- declaration
  [attributes]
  {:relation-id :import/people
   :source-instance-id (random-uuid)
   :domain :person
   :identity-epoch 0
   :identity-attribute :import/row
   :scope {:id "people" :kind :full :parameters {}}
   :attributes attributes})

(defn- category
  [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (:error (ex-data e)))))

(deftest csv-maps-typed-cells-and-joins-native-facts
  (let
    [filename (path "people.csv")
     _
     (spit
       filename
       (str "\uFEFF\"id\",name,active,note\r\n"
            "1,\"Áda, \"\"A\"\"\r\n"
            "Lovelace\",true,\r\n"
            "2,Grace,false,\"\"")
       :encoding
       "UTF-8")

     export (csv/manifest filename (random-uuid))
     accepted (csv/accept-mapping
                (declaration {:import/id (attr :long [:field "id"])
                              :import/name (attr :string [:field "name"])
                              :import/active (attr :boolean [:field "active"])
                              :import/note (attr :string [:field "note"])
                              :import/empty (assoc (attr :string
                                                         [:field "note"])
                                                   :conversion
                                                   {:version 1 :empty :keep})})
                export)
     source (csv/source accepted (profile filename))
     conn (d/get-conn (path "native")
                      {:native/id {:db/valueType :db.type/long}})]
    (try (is (= ["id" "name" "active" "note"] (:columns export)))
         (is (= 2 (:records export)))
         (d/transact! conn [{:native/id 1 :native/team "Research"}])
         (is (= #{["Áda, \"A\"\r\nLovelace" "Research"]}
                (d/q '[:find ?name ?team :in $ $file :where
                       [?n :native/id ?id] [?n :native/team ?team]
                       [$file ?e :import/id ?id] [$file ?e :import/name ?name]
                       [$file ?e :import/active true]]
                     @conn
                     source)))
         (is (empty? (d/q '[:find ?note :in $file :where
                            [$file _ :import/note ?note]]
                          source)))
         (is (= #{[""]}
                (d/q '[:find ?note :in $file :where
                       [$file _ :import/empty ?note]]
                     source)))
         (is (= :query-source/invalid
                (category #(csv/accept-mapping
                             (declaration {:import/id
                                           (attr :long [:field "unknown"])})
                             export))))
         (is (= :query-source/invalid
                (category #(jsonl/source accepted (profile filename)))))
         (finally (d/close conn)))))

(deftest jsonl-maps-nested-fields-and-arrays
  (let [filename (path "people.jsonl")
        _        (spit
                   filename
                   (str
                     "{\"id\":1,\"details\":{\"name\":\"Ada\"},"
                     "\"tags\":[\"a\",null,\"a\",\"b\"],\"price\":1.25}\r\n"
                     "{\"id\":2,\"details\":null,\"tags\":[],\"price\":null}"))
        export   (jsonl/manifest filename (random-uuid))
        accepted (jsonl/accept-mapping
                   (declaration
                     {:import/id (attr :long [:field "id"])
                      :import/name (attr :string [:path ["details" "name"]])
                      :import/tag (assoc (attr :string [:field "tags"])
                                         :extraction {:shape :elements
                                                      :expression [:field
                                                                   "tags"]}
                                         :cardinality :many)
                      :import/price (attr :bigdec [:field "price"])})
                   export)
        source   (jsonl/source accepted (profile filename))]
    (is (= 2 (:records export)))
    (is (= #{[1 "Ada" "a" 1.25M] [1 "Ada" "b" 1.25M]}
           (d/q '[:find ?id ?name ?tag ?price :in $file :where
                  [$file ?e :import/id ?id] [$file ?e :import/name ?name]
                  [$file ?e :import/tag ?tag] [$file ?e :import/price ?price]]
                source)))
    (is (= #{[1 "Ada"]}
           (d/q '[:find ?id ?name :in $file :where
                  [$file ?e :import/id ?id] [$file ?e :import/name ?name]]
                source)))))

(deftest invalid-and-oversized-records-are-rejected
  (let [filename (path "invalid")]
    (doseq [[manifest text options expected]
            [[csv/manifest "id,id\n1,2" {} :query-source/invalid]
             [csv/manifest "id,name\n1" {} :query-source/invalid]
             [csv/manifest "name\n\"a\"b" {} :query-source/invalid]
             [csv/manifest "name\n\"a" {} :query-source/invalid]
             [csv/manifest "name\n\"1234\n5678\"" {:max-record-bytes 8}
              :query-source/limit]
             [jsonl/manifest "{}\n\n" {} :query-source/invalid]
             [jsonl/manifest "{\"a\":null,\"a\":2}" {} :query-source/invalid]
             [jsonl/manifest "[]" {} :query-source/invalid]
             [jsonl/manifest "{} {}" {} :query-source/invalid]
             [jsonl/manifest "{\"a\":[[1]]}" {:max-depth 2}
              :query-source/limit]]]
      (testing text
        (spit filename text)
        (is (= expected
               (category #(manifest filename (random-uuid) options))))))
    (with-open [out (io/output-stream filename)]
      (.write out
              (byte-array [123 34 97 34 58 34 (unchecked-byte 255) 34 125])))
    (is (= :query-source/invalid
           (category #(jsonl/manifest filename (random-uuid)))))))

(deftest validation-fails-before-returning-a-partial-result
  (let [query      '{:find [?id]
                     :in [$f]
                     :where [[$f _ :import/id ?id]]
                     :limit 1}
        attributes (declaration {:import/id (attr :long [:field "id"])})]
    (doseq [[manifest accept source filename content]
            [[csv/manifest csv/accept-mapping csv/source (path "bad.csv")
              "id\n1\noops"]
             [jsonl/manifest jsonl/accept-mapping jsonl/source
              (path "bad.jsonl") "{\"id\":1}\n{\"id\":\"oops\"}"]]]
      (spit filename content)
      (let [provider (source (accept attributes
                                     (manifest filename (random-uuid)))
                             (profile filename))]
        (is (= :query-source/invalid (category #(d/q query provider))))
        (is (zero? (:live-spools (file/statistics provider))))))
    (is (empty? (.listFiles (io/file (path "spools")))))))

(deftest scans-exceeding-the-retained-memory-budget
  (let [payload (apply str (repeat 460 "x"))
        query   '{:find [?e]
                  :in [$f]
                  :where [[$f ?e :import/name "selected"]]
                  :query-source {:limits {:retained-bytes 1048576}}}]
    (doseq [[manifest accept source filename header record]
            [[csv/manifest csv/accept-mapping csv/source (path "large.csv")
              "name,payload\n" (fn [name] (str name "," payload "\n"))]
             [jsonl/manifest jsonl/accept-mapping jsonl/source
              (path "large.jsonl") ""
              (fn [name]
                (str "{\"name\":\""
                     name
                     "\",\"payload\":\""
                     payload
                     "\"}\n"))]]]
      (with-open [out (io/writer filename)]
        (.write out ^String header)
        (dotimes [n 2500]
          (.write out ^String (record (if (= 2499 n) "selected" "other")))))
      (let [export   (manifest filename (random-uuid) {:max-record-bytes 512})
            accepted (accept (declaration {:import/name (attr :string
                                                              [:field "name"])})
                             export)
            provider (source accepted (profile filename))]
        (is (> (:bytes export) 1048576))
        (is (= 1 (count (d/q query provider))))
        (is (= 2500 (:validated-records (file/statistics provider))))
        (is (zero? (:live-spools (file/statistics provider))))))))

(deftest record-ordinals-are-positions-in-every-format
  ;; Three exports of the same records with no id field. Position is the
  ;; data-record ordinal: the CSV header is not a record.
  (let [names   ["Ada" "Grace" "Edsger"]
        formats
        {:edn   [(fn [f]
                   (spit f (apply str (map #(str (pr-str {:name %}) "\n")
                                           names))))
                 file/manifest file/accept-mapping file/source :name]
         :csv   [(fn [f]
                   (spit f (apply str "name\n" (map #(str % "\n") names))))
                 csv/manifest csv/accept-mapping csv/source "name"]
         :jsonl [(fn [f]
                   (spit f (apply str (map #(str "{\"name\":\"" % "\"}\n")
                                           names))))
                 jsonl/manifest jsonl/accept-mapping jsonl/source "name"]}
        conn    (d/get-conn (path "native")
                            {:owner/position {:db/valueType :db.type/long}})]
    (try
      (d/transact! conn [{:owner/position 0 :owner/card "c0"}
                         {:owner/position 2 :owner/card "c2"}])
      (doseq [[fmt [write! manifest accept source field]] formats]
        (testing (name fmt)
          (let [filename (path (str "people." (name fmt)))
                _        (write! filename)
                export   (manifest filename (random-uuid))
                accepted (accept
                           (declaration
                             {:import/name (attr :string [:field field])
                              :import/position (attr :long
                                                     [:record-ordinal 0])
                              :import/ordinal (attr :long
                                                    [:record-ordinal])})
                           export)
                people   (source accepted (profile filename))]
            (is (= #{["Ada" 0 1] ["Grace" 1 2] ["Edsger" 2 3]}
                   (d/q '[:find ?name ?pos ?n :in $p :where
                          [$p ?e :import/name ?name]
                          [$p ?e :import/position ?pos]
                          [$p ?e :import/ordinal ?n]]
                        people)))
            (is (= #{["Grace"]}
                   (d/q '[:find ?name :in $p ?pos :where
                          [$p ?e :import/position ?pos]
                          [$p ?e :import/name ?name]]
                        people 1)))
            (is (= #{["Ada" "c0"] ["Edsger" "c2"]}
                   (d/q '[:find ?name ?card :in $ $p :where
                          [?o :owner/position ?pos] [?o :owner/card ?card]
                          [$p ?e :import/position ?pos]
                          [$p ?e :import/name ?name]]
                        @conn people)))
            (doseq [bad [(attr :long [:record-ordinal 2])
                         (attr :string [:record-ordinal])
                         (attr :long [:record-ordinal 0 1])
                         (assoc (attr :long [:record-ordinal])
                                :conversion {:version 1 :empty :keep})
                         (assoc (attr :long [:record-ordinal])
                                :extraction {:shape :elements
                                             :expression [:record-ordinal]}
                                :cardinality :many)]]
              (is (= :query-source/invalid
                     (category #(accept (declaration {:import/position bad})
                                        export)))
                  (pr-str bad))))))
      (finally (d/close conn)))))
