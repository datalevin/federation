(ns datalevin.federation.cards.main
  "Cards benchmark entry point.

  clojure -M:cards generate [options-edn]
  clojure -M:cards run [options-edn]"
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.pprint :as pp]
   [datalevin.federation.cards.generate :as gen]))

(def defaults
  {:url (or (System/getenv "CARDS_PG_URL")
            "jdbc:postgresql://localhost:5432/cards_bench")
   :work "benchmarks/cards/.work"
   :windows [:m1 :m6 :m24]
   :steps [:load :sources :windows :derive]})

(defn paths
  [{:keys [work]}]
  {:data (io/file work "data")
   :exports (io/file work "exports")
   :native (io/file work "native")
   :scan (io/file work "scan.edn")
   :manifest (io/file work "windows.edn")
   :results (io/file work "results")})

(defn- log [& xs] (binding [*out* *err*] (apply println xs)))

(defn- timed
  [label f]
  (let [start  (System/nanoTime)
        result (f)]
    (log label (format "%.1f s" (/ (- (System/nanoTime) start) 1e9)))
    result))

(defn generate!
  [{:keys [url windows steps] :as options}]
  (let [{:keys [data exports native scan manifest]} (paths options)
        steps (set steps)]
    (gen/ensure-database! url)
    (when (steps :load)
      (let [stats (timed "load"
                         #(gen/load-log! url
                                         (io/file data
                                                  "card_transaction.v1.csv")))]
        (spit scan (pr-str stats))))
    (when (steps :sources)
      (log (timed "sources"
                  #(gen/write-sources! url data exports
                                       (edn/read-string (slurp scan))))))
    (when (steps :windows)
      (spit manifest
            (with-out-str
              (pp/pprint (timed "windows"
                                #(gen/window-manifest url windows))))))
    (when (steps :derive)
      (doseq [w windows]
        (log w (timed (str "derive " (name w))
                      #(gen/derive-window! url data exports native w)))))))

(defn -main
  [command & [opts]]
  (let [options (merge defaults (some-> opts edn/read-string))]
    (case command
      "generate" (generate! options)
      "run"      ((requiring-resolve 'datalevin.federation.cards.run/run!)
                  options))
    (shutdown-agents)
    (System/exit 0)))
