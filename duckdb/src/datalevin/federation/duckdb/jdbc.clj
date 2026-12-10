(ns ^:no-doc datalevin.federation.duckdb.jdbc
  "DuckDB catalog, connection properties, and scalar conversions."
  (:require [clojure.string :as str]
            [datalevin.federation.sql.jdbc :as jdbc])
  (:import [java.sql ResultSet]
           [java.util Properties UUID]
           [org.duckdb DuckDBDriver]))

(set! *warn-on-reflection* true)

(defn- connect! [{:keys [path]}]
  (let [properties (doto (Properties.)
                     (.setProperty "duckdb.read_only" "true")
                     (.setProperty "jdbc_stream_results" "true")
                     (.setProperty "enable_external_access" "false"))]
    (.connect (DuckDBDriver.) (str "jdbc:duckdb:" path) properties)))

(def ^:private column-sql
  "SELECT column_name, data_type, is_nullable FROM information_schema.columns
   WHERE table_catalog = current_database() AND table_schema = ? AND table_name = ?")

(defn- catalog! [context table column-names]
  (let [phase :acquisition
        names (vec (sort column-names))
        sql (if (seq names)
              (str column-sql " AND column_name IN (" (str/join ", " (repeat (count names) "?")) ")")
              column-sql)
        columns (jdbc/rows! context phase sql (into table names)
                            (fn [^ResultSet rs]
                              [(.getString rs 1) {:sql-type (.getString rs 2)
                                                  :nullable? (= "YES" (.getString rs 3))}]))
        key (jdbc/rows! context phase
              "SELECT unnest(constraint_column_names) FROM duckdb_constraints()
               WHERE database_name = current_database() AND schema_name = ? AND table_name = ?
                 AND constraint_type = 'PRIMARY KEY'"
              table (fn [^ResultSet rs] (.getString rs 1)))]
    ;; A table always has columns; none means no such table.
    (when (seq columns)
      {:table table :columns (into {} columns) :primary-key key})))

(defn- logical-type [sql-type]
  (when (string? sql-type)
    (case sql-type
      ("TINYINT" "SMALLINT" "INTEGER" "BIGINT" "UTINYINT" "USMALLINT" "UINTEGER") :long
      "VARCHAR" :string
      "BOOLEAN" :boolean
      "UUID" :uuid
      "FLOAT" :float
      "DOUBLE" :double
      (when (re-matches #"DECIMAL\([0-9]+,\s*[0-9]+\)" sql-type) :bigdec))))

(defn- projection [column type maximum]
  (let [column (jdbc/identifier column)]
    (if (= type :string)
      (str "CASE WHEN octet_length(encode(" column ")) <= " maximum " THEN " column " END")
      column)))

(defn- scalar [^ResultSet result index type _]
  ;; A projected NULL can only come from the VARCHAR size guard.
  (let [i (int index)
        x (case type
            :long (.getLong result i)
            :string (.getString result i)
            :boolean (.getBoolean result i)
            :uuid (some-> (.getString result i) UUID/fromString)
            :float (.getFloat result i)
            :double (.getDouble result i)
            :bigdec (.getBigDecimal result i))]
    (when (.wasNull result) (jdbc/fail! :query-source/limit :fetch))
    x))

(def engine
  {:provider :duckdb :domain-tag :duckdb/table :label "DuckDB"
   :key-types #{:long :string :boolean :uuid} :logical-type logical-type
   :valid-path? #(not (str/includes? % ";"))
   :connect! connect! :catalog! catalog! :projection projection :scalar scalar})
