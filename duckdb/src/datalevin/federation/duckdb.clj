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
  :compute-context-id, with optional :max-row-bytes for bounded VARCHAR reads."
  [accepted profile]
  (sql/source jdbc/engine accepted profile))
