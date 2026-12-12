(ns datalevin.federation.cards.run
  "Run the Cards tasks through Datalevin federation and check them against
  the PostgreSQL oracle."
  (:refer-clojure :exclude [run!])
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.pprint :as pp]
   [clojure.string :as str]
   [datalevin.core :as d]
   [datalevin.federation.bench.common :as c]
   [datalevin.federation.cards.sources :as sources])
  (:import
   [java.io Writer]
   [java.time LocalDateTime]))

(def raised-limits
  "Limits for a task that fails under the defaults; reported as raised."
  {:external-requests 1000000
   :retained-bytes    (* 8 1024 1024 1024)
   :spill-bytes       (* 8 1024 1024 1024)
   :result-rows       100000000
   :result-bytes      (* 4 1024 1024 1024)})

(def defaults
  {:forms [:rules :expanded]
   :warm 5
   :bulk-warm 1
   :timeout-ms 900000
   :limits {}
   :raised-limits raised-limits
   :explain? true
   :tasks nil})

(def ^:private home "benchmarks/cards")

(defn tasks
  []
  (edn/read-string (slurp (io/file home "queries" "tasks.edn"))))

(defn rules
  []
  (edn/read-string (slurp (io/file home "queries" "rules.edn"))))

(defn reference-sql
  [id window]
  (str/replace (slurp (io/file home "sql" (str id ".sql")))
               "{dims}" (str "dims_" (name window))))

(defn- uses-rules?
  [task]
  (some (fn [q] (some #{'%} (:in q))) (:queries task)))

(defn- normalize-task
  [task]
  (let [q (:query task)]
    (assoc task :queries (if (vector? q) q [q]))))

;; Posts turn the raw query answers into the task's answer.

(defmulti post (fn [task _] (:post task)))

(defmethod post nil [_ [rows]] rows)

(defmethod post :top-20-spend-ratio
  [_ [rows]]
  (->> rows
       (sort-by (fn [[pos sum income]] [(- (/ (double sum) income)) pos]))
       (take 20)
       set))

(defmethod post :home-share
  [_ [home total]]
  (let [totals (into {} total)]
    (set (for [[pos n] home] [pos n (totals pos)]))))

(defmethod post :fraud-rate
  [_ [all fraud]]
  (let [frauds (into {} fraud)]
    (set (for [[desc n] all] [desc n (get frauds desc 0)]))))

(defmethod post :bulk-rows
  [_ [placed unplaced]]
  (concat placed
          (map (fn [[id pos mcc chip amt fraud]]
                 [id pos nil mcc chip amt fraud])
               unplaced)))

;; Execution

(defn- args
  [query inputs]
  (mapv (fn [sym]
          (let [k (keyword (str/replace (str sym) #"^[?$]" ""))]
            (cond
              (= '$ sym) (:native inputs)
              (= '% sym) (:rules inputs)
              :else (if (contains? inputs k)
                      (inputs k)
                      (throw (ex-info "Unbound input" {:input sym}))))))
        (:in query)))

(defn- run-query
  [query inputs form options]
  (let [query (assoc query
                     :timeout (:timeout-ms options)
                     :query-source {:limits (:limits options)})]
    (if (and (= form :expanded) (some '#{%} (:in query)))
      (c/merge-union (:find query)
                     (mapv #(set (apply d/q % (args % inputs)))
                           (c/expand query (:rules inputs))))
      (apply d/q query (args query inputs)))))

(defn- run-task
  [task inputs form options]
  (post task (mapv #(run-query % inputs form options) (:queries task))))

(defn- bulk-write!
  [path rows]
  (with-open [^Writer w (io/writer path)]
    (doseq [row rows]
      (.write w (str (str/join "\t" (map c/canonical row)) "\n")))))

(defn- measure
  [task inputs form options window]
  (let [bulk?  (= :bulk (:kind task))
        out    (io/file (:results-dir options)
                        (str (name (:id task)) "-" (name window) "-"
                             (name form) ".tsv"))
        once   #(c/attempt
                  (fn []
                    (let [rows (run-task task inputs form options)]
                      (if bulk?
                        (do (bulk-write! out rows) (c/row-checksum rows))
                        rows))))
        cold   (once)
        warm   (if (= :ok (:status cold))
                 (vec (repeatedly (if bulk?
                                    (:bulk-warm options)
                                    (:warm options))
                                  once))
                 [])]
    {:first cold :attempts (into [cold] warm)}))

(defn- explain
  [task inputs options]
  (vec (for [q (:queries task)]
         (let [q (assoc q
                        :timeout (:timeout-ms options)
                        :query-source {:limits (:limits options)})]
           (c/executed-plan q (args q inputs))))))

(defn- check
  [task expected result]
  (if (= :bulk (:kind task))
    (let [want (c/row-checksum expected)]
      (if (= want result)
        {:status :ok :rows (first result) :checksum (second result)}
        {:status :mismatch :expected want :actual result}))
    (c/compare-answers expected result)))

(defn- log [& xs] (binding [*out* *err*] (apply println xs) (flush)))

(defn- measured-form
  [task inputs form options window expected]
  (let [{cold :first attempts :attempts}
        (measure task inputs form options window)
        ok?    (every? #(= :ok (:status %)) attempts)
        answer (if (= :ok (:status cold))
                 (check task expected (:result cold))
                 (:failure cold))
        plan   (when (and ok?
                          (:explain? options)
                          (= form :rules)
                          (not= :bulk (:kind task)))
                 (explain task inputs options))
        ms     #(/ (:elapsed-ns %) 1e6)]
    (log "  " (name form) (name (:limit-profile options))
         (if ok?
           (format "%s, cold %.0f ms, warm %.0f ms" (name (:status answer))
                   (ms cold)
                   (double (:warm-median-ms (c/summary attempts)
                                            (ms cold))))
           (str "failed " (pr-str (:failure cold)))))
    (cond-> {:status (if ok? (:status answer) :failed)
             :limits (:limit-profile options)
             :answer answer
             :timings (when ok? (c/summary attempts))
             :failures (vec (keep :failure attempts))}
      plan (assoc :executed-plan plan))))

(defn- limit-failure?
  [result]
  (some #(= :query-source/limit (:error %)) (:failures result)))

(defn- run-form
  "Measure under the default limits; after a limit failure, measure again
  under the raised limits and report both."
  [task inputs form options window expected]
  (let [default (measured-form task inputs form
                               (assoc options :limit-profile :default)
                               window expected)]
    (if (and (limit-failure? default)
             (:raised-limits options))
      (assoc (measured-form task inputs form
                            (assoc options
                                   :limit-profile :raised
                                   :limits (merge (:limits options)
                                                  (:raised-limits options)))
                            window expected)
             :default-limits default)
      default)))

(defn- run-window
  [options manifest window inputs]
  (let [{:keys [lo hi id user]} (manifest window)
        params {:lo (LocalDateTime/parse lo)
                :hi (LocalDateTime/parse hi)
                :id id :a id :b (+ id 1000) :u user}
        inputs (merge inputs params)
        chosen (some-> (:tasks options) set)]
    (vec
      (for [task  (map normalize-task (tasks))
            :when (or (nil? chosen) (chosen (:id task)))]
        (let [oracle   (c/attempt #(c/sql-rows (:url options)
                                               (reference-sql
                                                 (:sql task) window)
                                               params))
              expected (:result oracle)
              forms    (if (uses-rules? task)
                         (:forms options)
                         [:rules])]
          (log (name window) (name (:id task))
               (format "oracle %.0f ms, %s rows"
                       (/ (:elapsed-ns oracle) 1e6)
                       (some-> expected count)))
          {:task (:id task)
           :window window
           :kind (or (:kind task) :interactive)
           :oracle (-> (dissoc oracle :result)
                       (assoc :ms (/ (:elapsed-ns oracle) 1e6)))
           :forms (into {}
                        (for [form forms]
                          [form (run-form task inputs form options window
                                          expected)]))})))))

(defn run!
  [{:keys [url work windows] :as options}]
  (let [options   (merge defaults options)
        manifest  (edn/read-string (slurp (io/file work "windows.edn")))
        results   (io/file work "results")
        stamp     (str/replace (str (LocalDateTime/now)) #"[:.]" "-")
        options   (assoc options :results-dir results)
        _         (.mkdirs results)
        bank      (sources/bank url)
        exports   (sources/exports (io/file work "exports"))
        inputs    {:txn (:txn bank) :cards (:cards bank) :err (:err bank)
                   :crm (:crm exports) :mcc (:mcc exports)
                   :rules (rules)}
        report
        {:benchmark :cards
         :environment (c/environment)
         :postgres (c/postgres-settings url)
         :options (dissoc options :results-dir)
         :windows (select-keys manifest windows)
         :results
         (vec (mapcat
                (fn [window]
                  (let [conn (d/get-conn (str (io/file work "native"
                                                       (name window))))]
                    (try
                      (run-window options manifest window
                                  (assoc inputs :native (d/db conn)))
                      (finally (d/close conn)))))
                windows))}
        out       (io/file results (str "cards-" stamp ".edn"))]
    (.mkdirs results)
    (spit out (with-out-str (pp/pprint report)))
    (log "report" (str out))
    report))
