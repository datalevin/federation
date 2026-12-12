(ns datalevin.federation.postgres-job-split
  "Run original JOB queries across two independent PostgreSQL sources."
  (:refer-clojure :exclude [run!])
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [datalevin.federation.postgres :as pg]
   [datalevin.federation.postgres-job-sql :as sql]
   [datalevin.federation.postgres-job-suite :as suite]
   [datalevin.query.source.control :as control])
  (:import
   [java.util UUID]))

(def placement
  (into (sorted-map)
        (mapcat (fn [[source tables]] (map #(vector % source) tables)))
        {:people ["aka_name" "cast_info" "char_name" "comp_cast_type"
                  "complete_cast" "name" "person_info" "role_type"]
         :titles ["aka_title" "company_name" "company_type" "info_type"
                  "keyword" "kind_type" "link_type" "movie_companies"
                  "movie_info" "movie_info_idx" "movie_keyword" "movie_link"
                  "title"]}))

(defn- summarize
  [entries corpus samples]
  (let [by-scope (group-by :scope entries)
        expected (frequencies (map :scope corpus))]
    (assoc (suite/summary entries (count corpus) samples)
           :by-scope
           (into (sorted-map)
                 (map (fn [[scope n]]
                        [scope (suite/summary (by-scope scope) n samples)]))
                 expected))))

(defn run!
  [{:keys [oracle people titles]} opts output]
  (let
    [options (suite/options! (dissoc opts :explain?))
     explain? (get opts :explain? true)
     _ (when-not (and (boolean? explain?)
                      (some? oracle)
                      (some? people)
                      (some? titles))
         (throw (ex-info "Supply an oracle and two JOB source profiles" {})))
     _ (when (.exists (io/file output))
         (throw (ex-info "JOB split report path already exists" {})))
     corpus (mapv (fn [entry]
                    (let [parsed  (sql/parse (:sql entry))
                          tables  (mapv second (:from parsed))
                          sources (into (sorted-set) (map placement) tables)]
                      (assoc entry
                             :tables tables
                             :sources (vec sources)
                             :scope (if (> (count sources) 1)
                                      :cross-source
                                      :single-source)
                             :required-tables (sql/required-tables parsed))))
                  (suite/corpus! options))
     tables (into (sorted-set) (mapcat :required-tables) corpus)
     _ (when-let [missing (seq (remove placement tables))]
         (throw (ex-info "JOB table missing from split placement"
                         {:tables missing})))
     prepare #(merge %
                     {:statement-timeout-ms (:timeout-ms options)
                      :max-row-bytes (:max-row-bytes options)})
     oracle (prepare oracle)
     routes (into {}
                  (map (fn [[k profile]] [k
                                          {:source-id (UUID/randomUUID)
                                           :profile (assoc (prepare profile)
                                                           :compute-context-id
                                                           k)}]))
                  {:people people :titles titles})
     route (comp routes placement)
     discovery (suite/attempt
                 #(into {}
                        (map (fn [table] [table
                                          (pg/discover (:profile (route table))
                                                       [(:schema options)
                                                        table])]))
                        tables))
     _ (when-not (= :ok (:status discovery))
         (throw (ex-info "JOB split catalog discovery failed"
                         (:failure discovery))))
     catalogs (:result discovery)
     sources! #(sql/routed-sources! route catalogs %)
     database-info
     (fn [profile]
       (suite/attempt
         #(suite/native!
            profile
            (str "SELECT version(), current_database(), datcollate FROM "
                 "pg_database WHERE datname=current_database()"))))

     report
     (atom
       {:format-version 1
        :workload :split-source-job
        :status :running
        :started-at (str (java.time.Instant/now))
        :options (assoc options :explain? explain?)
        :placement placement
        :effective-limits (merge control/default-limits (:limits options))
        :environment {:java (System/getProperty "java.version")
                      :clojure (clojure-version)
                      :os (System/getProperty "os.name")
                      :arch (System/getProperty "os.arch")
                      :max-heap-bytes (.maxMemory (Runtime/getRuntime))}
        :databases {:oracle (database-info oracle)
                    :people (database-info (get-in routes [:people :profile]))
                    :titles (database-info (get-in routes [:titles :profile]))}
        :timing-scope
        :client-wall-including-connect-snapshot-planning-execute-decode-close

        :excluded-from-query-time [:jvm-startup :catalog-discovery
                                   :mapping-acceptance
                                   :tuple-oracles :warmups :executed-plans]
        :discovery (dissoc discovery :result)
        :results []})]
    (suite/write-report! output @report)
    (doseq [[i entry] (map-indexed vector corpus)]
      (let [result (suite/run-routed-query! oracle
                                            options
                                            catalogs
                                            i
                                            (dissoc entry :required-tables)
                                            sources!
                                            explain?)]
        (swap! report update :results conj result)
        (swap! report assoc
          :summary
          (summarize (:results @report) corpus (:samples options)))
        (suite/write-report! output @report)
        (prn (select-keys result [:id :scope :sources :status]))
        (flush)))
    (swap! report assoc
      :status :complete
      :finished-at (str (java.time.Instant/now)))
    (suite/write-report! output @report)
    @report))

(defn- env-profile!
  [prefix]
  (let [url-var (str prefix "_URL")
        url     (System/getenv url-var)]
    (when (str/blank? url)
      (throw (ex-info "Missing JOB JDBC URL" {:variable url-var})))
    {:jdbc-url url
     :properties
     (into {}
           (keep (fn [property]
                   (when-let [v (System/getenv
                                  (str prefix "_" (str/upper-case property)))]
                     [property v])))
           ["user" "password"])}))

(defn -main
  [opts output]
  (when-not (and opts
                 output)
    (throw (ex-info "Pass EDN options and an output path" {})))
  (try (let [profiles {:oracle (env-profile! "POSTGRES_JOB")
                       :people (env-profile! "POSTGRES_JOB_PEOPLE")
                       :titles (env-profile! "POSTGRES_JOB_TITLES")}]
         (prn (:summary (run! profiles (edn/read-string opts) output))))
       (finally (shutdown-agents))))
