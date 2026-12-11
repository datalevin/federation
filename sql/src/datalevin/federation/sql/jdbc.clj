(ns ^:no-doc datalevin.federation.sql.jdbc
  "Driver-neutral JDBC statement ownership, request limits, and SQL quoting."
  (:require
   [clojure.java.io :as io]
   [clojure.string :as str]
   [datalevin.query.source :as spi])
  (:import
   [java.lang AutoCloseable]
   [java.sql Connection ResultSet SQLException Statement]))

(set! *warn-on-reflection* true)

(defn fail!
  [error phase]
  (throw (ex-info "SQL query source failed" {:error error :phase phase})))

(defn ensure!
  [condition phase]
  (when-not condition (fail! :query-source/invalid phase)))

(defn identifier?
  [x]
  (and (string? x)
       (not (str/blank? x))
       (not (str/includes? x "\u0000"))))

(defn identifier
  [x]
  (ensure! (identifier? x) :mapping)
  (str \" (str/replace x "\"" "\"\"") \"))

(defn table!
  [table]
  (ensure! (and (vector? table)
                (= 2 (count table))
                (every? identifier? table))
           :mapping)
  table)

(defn profile!
  "Validate a runtime profile. An engine adds its own keys through
  :profile-defaults and validates their values with :valid-profile?."
  [{:keys [valid-path? profile-defaults valid-profile?]} profile]
  (let [merged  (merge {:max-row-bytes 16384} profile-defaults profile)
        {:keys [path compute-context-id max-row-bytes]} merged
        allowed (into #{:path :compute-context-id :max-row-bytes}
                      (keys profile-defaults))]
    (ensure! (and (map? profile)
                  (every? allowed (keys profile))
                  (identifier? path)
                  (or (nil? valid-path?) (valid-path? path))
                  (some? compute-context-id)
                  (pos-int? max-row-bytes)
                  (<= max-row-bytes 1048576)
                  (or (nil? valid-profile?) (valid-profile? merged)))
             :profile)
    (assoc (select-keys merged allowed)
           :path
           (.getAbsolutePath (io/file path)))))

(defn check! [{:keys [control]}] (when control (spi/check-active! control)))

(defn call!
  "Run f, translating a driver failure. An engine's optional
  :arithmetic-error? recognizes its arithmetic failures, such as an
  aggregate overflow, which core reports the same way."
  [context phase f]
  (check! context)
  (try (f)
       (catch SQLException e
         (check! context)
         (fail! (if (some-> (get-in context [:engine :arithmetic-error?])
                            (apply [e]))
                  :query-source/arithmetic
                  :query-source/provider)
                phase))))

(defn close!
  [resource]
  (when resource
    (try (.close ^AutoCloseable resource) (catch Exception _ nil))))

(defn disconnect!
  "Return a connection obtained from connect!. Never throws."
  [{:keys [disconnect!]} profile connection]
  (when connection
    (if disconnect!
      (try (disconnect! profile connection) (catch Exception _ nil))
      (close! connection))))

(defn connect!
  ^Connection [{:keys [connect!] :as engine} {:keys [path] :as profile}]
  (ensure! (.isFile (io/file path)) :acquisition)
  (call! nil
         :acquisition
         #(let [^Connection connection (connect! profile)]
            (try (.setAutoCommit connection false)
                 (ensure! (.isReadOnly connection) :acquisition)
                 connection
                 (catch Throwable e
                   (disconnect! engine profile connection)
                   (throw e))))))

(defn interrupt!
  [active]
  (when-let [^Statement statement @active]
    (try (.cancel statement) (catch SQLException _ nil))))

(defn close-result!
  [active {:keys [statement result]}]
  (when statement
    (compare-and-set! active statement nil)
    (close! result)
    (close! statement)))

(defn execute!
  [{:keys [^Connection connection control limiter active] :as context} phase sql
   parameters]
  (call! context
         phase
         #(let [permit (when control (spi/acquire-request! limiter))]
            (try (let [statement (.prepareStatement connection ^String sql)]
                   (reset! active statement)
                   (try (check! context)
                        (doseq [[index parameter] (map-indexed vector
                                                               parameters)]
                          (.setObject statement (inc (int index)) parameter))
                        {:statement statement :result (.executeQuery statement)}
                        (catch Throwable e
                          (close-result! active {:statement statement})
                          (throw e))))
                 (finally (close! permit))))))

(defn rows!
  [context phase sql parameters read-row]
  (let [{:keys [^ResultSet result] :as opened}
        (execute! context phase sql parameters)]
    (try (call!
           context
           phase
           #(loop [rows []]
              (check! context)
              (if (.next result) (recur (conj rows (read-row result))) rows)))
         (finally (close-result! (:active context) opened)))))

(defn relation [table] (str/join "." (map identifier (table! table))))
