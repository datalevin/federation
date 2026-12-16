(ns ^:no-doc datalevin.federation.duckdb.jdbc
  "DuckDB catalog, connection properties, and scalar conversions."
  (:require
   [clojure.string :as str]
   [datalevin.federation.sql.jdbc :as jdbc])
  (:import
   [java.io File IOException]
   [java.nio.file Files LinkOption]
   [java.sql ResultSet]
   [java.util Properties UUID]
   [java.util.concurrent ScheduledFuture ScheduledThreadPoolExecutor
    ThreadFactory TimeUnit]
   [org.duckdb DuckDBConnection DuckDBDriver]))

(set! *warn-on-reflection* true)

(defn- open-instance
  ^DuckDBConnection [path]
  (let [properties (doto (Properties.)
                     (.setProperty "duckdb.read_only" "true")
                     (.setProperty "jdbc_stream_results" "true")
                     (.setProperty "enable_external_access" "false"))]
    (.connect (DuckDBDriver.) (str "jdbc:duckdb:" path) properties)))

;; Opening a database file costs milliseconds of catalog loading and discards
;; DuckDB's buffer cache, so sessions duplicate connections from one read-only
;; instance per file. Its lock protects the opened file, but another file
;; can replace it at the same path.
(defonce ^:private instances (atom {}))
(def ^:private instance-lock (Object.))

(defonce ^:private scheduler
  (delay (doto (ScheduledThreadPoolExecutor.
                 1
                 (reify
                   ThreadFactory
                   (newThread [_ task]
                     (doto (Thread. ^Runnable task
                                    "datalevin-federation-duckdb-idle")
                       (.setDaemon true)))))
           (.setRemoveOnCancelPolicy true))))

(defn- close-instance!
  [path]
  ;; Callers hold instance-lock.
  (when-let [{:keys [root ^ScheduledFuture timer]} (get @instances path)]
    (when timer (.cancel timer false))
    (swap! instances dissoc path)
    (jdbc/close! root)))

(defn- file-key
  [^String path]
  (try
    (Files/getAttribute (.toPath (File. path))
                        "basic:fileKey"
                        (make-array LinkOption 0))
    (catch IOException _
      (jdbc/fail! :query-source/snapshot-lost :acquisition))))

(defn- current-instance!
  [path]
  ;; Callers hold instance-lock. DuckDB may itself reuse an open database
  ;; by path, so the old instance must drain before we open its replacement.
  (let [key    (file-key path)
        cached (get @instances path)]
    (cond
      (and (some? key)
           (= key (:file-key cached)))
      cached

      (and cached
           (pos? (long (:sessions cached))))
      (do
        (swap! instances assoc-in [path :released?] true)
        (jdbc/fail! :query-source/snapshot-lost :acquisition))

      :else
      (do
        (when cached (close-instance! path))
        (let [root (open-instance path)]
          (try
            ;; Do not publish a root if the path changed during open.
            (when-not (= key (file-key path))
              (jdbc/fail! :query-source/snapshot-lost :acquisition))
            {:root root :file-key key :sessions 0 :released? (nil? key)}
            (catch Throwable e
              (jdbc/close! root)
              (throw e))))))))

(defn- connect!
  [{:keys [path]}]
  (locking instance-lock
    (let [{:keys [^DuckDBConnection root sessions ^ScheduledFuture timer]
           :as instance}
          (current-instance! path)]
      (when timer (.cancel timer false))
      (swap! instances assoc path (dissoc instance :timer))
      (try (let [connection (.duplicate root)]
             (swap! instances assoc-in [path :sessions] (inc (long sessions)))
             connection)
           (catch Throwable e
             (when (zero? (long sessions)) (close-instance! path))
             (throw e))))))

(defn- idle!
  [path token]
  (locking instance-lock
    (let [{:keys [sessions timer]} (get @instances path)]
      (when (and (identical? token timer)
                 (zero? (long sessions)))
        (close-instance! path)))))

(defn- disconnect!
  [{:keys [path idle-ms]} connection]
  (jdbc/close! connection)
  (locking instance-lock
    (when-let [{:keys [sessions released?]} (get @instances path)]
      (let [sessions (dec (long sessions))]
        (cond (pos? sessions)
              (swap! instances assoc-in [path :sessions] sessions)
              (or released? (zero? (long idle-ms))) (close-instance! path)
              :else
              (let [token (promise)
                    timer (.schedule ^ScheduledThreadPoolExecutor @scheduler
                                     ^Runnable #(idle! path @token)
                                     (long idle-ms)
                                     TimeUnit/MILLISECONDS)]
                (deliver token timer)
                (swap! instances assoc
                  path
                  (assoc (get @instances path) :sessions 0 :timer timer))))))))

(defn release!
  "Close the cached instance for path now, or when its last session ends."
  [path]
  (locking instance-lock
    (when-let [{:keys [sessions]} (get @instances path)]
      (if (pos? (long sessions))
        (swap! instances assoc-in [path :released?] true)
        (close-instance! path))))
  nil)

(defn cached-sessions
  "Open sessions on the cached instance for path, or nil when none is cached."
  [path]
  (:sessions (get @instances path)))

(def ^:private column-sql
  "SELECT column_name, data_type, is_nullable FROM information_schema.columns
   WHERE table_catalog = current_database() AND table_schema = ? AND table_name
   = ?")

(defn- catalog!
  [context table column-names]
  (let
    [phase :acquisition
     names (vec (sort column-names))
     sql (if (seq names)
           (str column-sql
                " AND column_name IN ("
                (str/join ", " (repeat (count names) "?"))
                ")")
           column-sql)
     columns (jdbc/rows! context
                         phase
                         sql
                         (into table names)
                         (fn [^ResultSet rs] [(.getString rs 1)
                                              {:sql-type (.getString rs 2)
                                               :nullable?
                                               (= "YES" (.getString rs 3))}]))
     ;; Read the key columns as one list to keep their declared order.
     key
     (or
       (first
         (jdbc/rows!
           context
           phase
           (str "SELECT constraint_column_names FROM duckdb_constraints()\n"
                "                          WHERE database_name = "
                "current_database() AND schema_name = ? AND table_name = ?\n"
                "                            AND constraint_type = 'PRIMARY "
                "KEY'")
           table
           (fn [^ResultSet rs] (mapv str (.getArray (.getArray rs 1))))))
       [])]
    ;; A table always has columns; none means no such table.
    (when (seq columns)
      {:table table :columns (into {} columns) :primary-key key})))

(defn- logical-type
  [sql-type]
  (when (string? sql-type)
    (case sql-type
      ("TINYINT"
       "SMALLINT"
       "INTEGER"
       "BIGINT"
       "UTINYINT"
       "USMALLINT"
       "UINTEGER")
      :long
      "VARCHAR" :string
      "BOOLEAN" :boolean
      "UUID" :uuid
      "FLOAT" :float
      "DOUBLE" :double
      (when (re-matches #"DECIMAL\([0-9]+,\s*[0-9]+\)" sql-type) :bigdec))))

(defn- projection
  [column type maximum]
  (let [column (jdbc/identifier column)]
    (if (= type :string)
      (str "CASE WHEN octet_length(encode("
           column
           ")) <= "
           maximum
           " THEN "
           column
           " END")
      column)))

(defn- scalar
  [^ResultSet result index type _]
  ;; A projected NULL can only come from the VARCHAR size guard.
  (let [i (int index)
        x (case type
            :long (.getLong result i)
            :string (.getString result i)
            :boolean (.getBoolean result i)
            :uuid (some-> (.getString result i)
                          UUID/fromString)
            :float (.getFloat result i)
            :double (.getDouble result i)
            :bigdec (.getBigDecimal result i))]
    (when (.wasNull result) (jdbc/fail! :query-source/limit :fetch))
    x))

(defn- row-count!
  "The table's row count from DuckDB's catalog, without scanning it."
  [context {:keys [table]}]
  (first
    (jdbc/rows!
      context
      :acquisition
      (str "SELECT estimated_size FROM duckdb_tables()\n"
           "            WHERE database_name = current_database() AND "
           "schema_name = ? AND table_name = ?")
      table
      (fn [^ResultSet rs] (.getLong rs 1)))))

(defn- binary-order [column _] (str column " COLLATE C"))

(def ^:private relational
  {:text #(str % " COLLATE C") :bytes #(str "octet_length(encode(" % "))")})

(defn- arithmetic-error?
  "DuckDB sets no SQLSTATE. Its out-of-range errors and numeric casts that
  overflow name the failure in the message."
  [^java.sql.SQLException e]
  (let [message (str (.getMessage e))]
    (or (str/starts-with? message "Out of Range Error:")
        (and (str/starts-with? message "Conversion Error:")
             (str/includes? message "out of range")))))

(def engine
  {:provider :duckdb
   :domain-tag :duckdb/table
   :label "DuckDB"
   :key-types #{:long :string :boolean :uuid}
   :logical-type logical-type
   :filter-types #{:long :string :boolean :uuid :double}
   :valid-path? #(not (str/includes? % ";"))
   :profile-defaults {:idle-ms 5000}
   :valid-profile? #(nat-int? (:idle-ms %))
   :connect! connect!
   :disconnect! disconnect!
   :catalog! catalog!
   :projection projection
   :scalar scalar
   :row-count! row-count!
   :binary-order binary-order
   :key-set-join? true
   :nan #(str "isnan(" % ")")
   :arithmetic-error? arithmetic-error?
   :relational relational})
