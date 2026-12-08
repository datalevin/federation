(ns datalevin.federation.sqlite
  "Read-only SQLite table snapshots for Datalevin queries."
  (:require [datalevin.federation.sql :as sql]
            [datalevin.federation.sql.jdbc :as jdbc]
            [datalevin.federation.sql.mapping :as mapping]
            [datalevin.federation.sqlite.jdbc :as sqlite]))

(defn discover
  "Read column metadata and the primary key from [\"main\" table] in a local file."
  [profile table]
  (or (sql/discover sqlite/engine profile table)
      (jdbc/fail! :query-source/unsupported :acquisition)))

(defn accept-mapping
  "Accept a discovered SQLite table and its scalar attribute mappings without I/O."
  [catalog declaration]
  (mapping/accept-mapping sqlite/engine catalog declaration))

(defn source
  "Reopen an accepted mapping without I/O. The profile supplies :path and
  :compute-context-id, with optional :max-row-bytes for text and BLOB reads."
  [accepted profile]
  (sql/source sqlite/engine accepted profile))
