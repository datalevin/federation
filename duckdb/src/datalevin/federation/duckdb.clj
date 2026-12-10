(ns datalevin.federation.duckdb
  "Read-only DuckDB table snapshots for Datalevin queries."
  (:require [datalevin.federation.duckdb.jdbc :as jdbc]
            [datalevin.federation.sql :as sql]
            [datalevin.federation.sql.jdbc :as sql.jdbc]
            [datalevin.federation.sql.mapping :as mapping]))

(defn discover
  "Read column metadata and the primary key from [schema table] in a local file."
  [profile table]
  (or (sql/discover jdbc/engine profile table)
      (sql.jdbc/fail! :query-source/unsupported :acquisition)))

(defn accept-mapping
  "Accept a discovered table and its scalar attribute mappings without I/O."
  [catalog declaration]
  (mapping/accept-mapping jdbc/engine catalog declaration))

(defn source
  "Reopen an accepted mapping without I/O. The profile supplies :path and
  :compute-context-id, with optional :max-row-bytes for bounded VARCHAR reads
  and :idle-ms, how long the shared read-only instance stays open after its
  last query (default 5000, 0 closes it at once)."
  [accepted profile]
  (sql/source jdbc/engine accepted profile))

(defn release!
  "Close the shared read-only instance for the profile's file, so a writer can
  open it. An instance still in use closes when its last query ends."
  [profile]
  (jdbc/release! (:path (sql.jdbc/profile! jdbc/engine profile))))
