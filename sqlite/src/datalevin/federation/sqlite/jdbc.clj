(ns ^:no-doc datalevin.federation.sqlite.jdbc
  "SQLite catalog, storage-class validation, and bounded scalar reads."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [datalevin.federation.sql.jdbc :as jdbc :refer [ensure! fail!]])
  (:import [java.nio ByteBuffer]
           [java.nio.charset Charset CharacterCodingException CodingErrorAction StandardCharsets]
           [java.sql ResultSet]
           [java.util Locale]
           [org.sqlite JDBC SQLiteConfig]))

(set! *warn-on-reflection* true)

(defn- connect! [{:keys [path]}]
  (let [config (doto (SQLiteConfig.)
                 (.setReadOnly true)
                 (.setBusyTimeout 1000)
                 (.enableLoadExtension false))
        uri (.toASCIIString (.toURI (io/file path)))]
    (.connect (JDBC.) (str "jdbc:sqlite:" uri) (.toProperties config))))

(def ^:private encodings
  {"UTF-8" StandardCharsets/UTF_8, "UTF-16LE" StandardCharsets/UTF_16LE,
   "UTF-16BE" StandardCharsets/UTF_16BE})

(defn- upper-case [^String text]
  (.toUpperCase text Locale/ROOT))

(defn- logical-type [sql-type]
  (when (string? sql-type)
    ;; SQLite determines affinity by applying these checks in this order.
    (let [type (upper-case sql-type)]
      (cond
        (str/includes? type "INT") :long
        (some #(str/includes? type %) ["CHAR" "CLOB" "TEXT"]) :string
        (or (str/blank? type) (str/includes? type "BLOB")) :bytes
        (some #(str/includes? type %) ["REAL" "FLOA" "DOUB"]) :double))))

(defn- rowid-key? [context [schema table] key-columns without-rowid?]
  (and (not without-rowid?) (= 1 (count key-columns))
       (= "INTEGER" (some-> (first key-columns) :sql-type upper-case))
       ;; A column declared INTEGER PRIMARY KEY DESC has a separate index.
       (empty? (jdbc/rows! context :acquisition
                 "SELECT 1 FROM pragma_index_list(?, ?) WHERE origin = 'pk' LIMIT 1"
                 [table schema] (constantly true)))))

(defn- catalog! [context [schema table :as locator] column-names]
  (when (= "main" schema)
    (when-let [[without-rowid? strict?]
               (first (jdbc/rows! context :acquisition
                        "SELECT wr, strict FROM pragma_table_list(?)
                         WHERE schema = ? AND name = ? AND type = 'table'"
                        [table schema table]
                        (fn [^ResultSet rs] [(pos? (.getInt rs 1)) (pos? (.getInt rs 2))])))]
      (let [names (vec (sort column-names))
            base "SELECT name, type, \"notnull\", pk FROM pragma_table_xinfo(?, ?) WHERE hidden = 0"
            sql (if (seq names)
                  (str base " AND (pk > 0 OR name IN (" (str/join ", " (repeat (count names) "?")) "))")
                  base)
            columns (jdbc/rows! context :acquisition sql (into [table schema] names)
                      (fn [^ResultSet rs]
                        {:name (.getString rs 1) :sql-type (.getString rs 2)
                         :not-null? (pos? (.getInt rs 3)) :key-position (.getInt rs 4)}))
            key-columns (sort-by :key-position (filter #(pos? (:key-position %)) columns))
            primary-key (mapv :name key-columns)
            key-set (set primary-key)
            rowid? (rowid-key? context locator key-columns without-rowid?)
            include? (if (seq names) (set names) (constantly true))
            physical (into {}
                           (comp (filter #(include? (:name %)))
                                 (map (fn [{:keys [name sql-type not-null?]}]
                                        [name {:sql-type sql-type
                                               :nullable? (not (or not-null?
                                                                (and (key-set name)
                                                                     (or strict? without-rowid? rowid?))))}])))
                           columns)
            encoding (first (jdbc/rows! context :acquisition "PRAGMA encoding" []
                              (fn [^ResultSet rs] (upper-case (.getString rs 1)))))]
        (ensure! (contains? encodings encoding) :acquisition)
        {:table locator :columns physical :primary-key primary-key :encoding encoding
         :strict? strict? :rowid-key? rowid?}))))

(def ^:private storage-class {:long "integer", :string "text", :bytes "blob"})

(defn- verify! [context {:keys [table primary-key columns strict? rowid-key?]}]
  ;; NOT NULL and PRIMARY KEY do not enforce storage class on ordinary SQLite
  ;; tables. Check these keys before planning can rely on SQL equality.
  (when-not (or strict? rowid-key?)
    (let [checks (map #(str "typeof(" (jdbc/identifier %) ") <> ?") primary-key)
          types (mapv #(storage-class (logical-type (get-in columns [% :sql-type]))) primary-key)
          found (jdbc/rows! context :acquisition
                  (str "SELECT 1 FROM " (jdbc/relation table) " WHERE " (str/join " OR " checks) " LIMIT 1")
                  types (constantly true))]
      (ensure! (empty? found) :acquisition))))

(defn- projection [column type maximum]
  (let [column (jdbc/identifier column)]
    (if (#{:string :bytes} type)
      (let [bytes (if (= :string type) (str "CAST(" column " AS BLOB)") column)]
        ;; Preserve the distinction between a storage-class mismatch and a
        ;; value that is too large to transfer to the JVM.
        (str "CASE WHEN typeof(" column ") <> '" (storage-class type) "' THEN 0"
             " WHEN length(" bytes ") <= " maximum " THEN " bytes " END"))
      column)))

(defn- decode-text [^bytes bytes ^Charset charset]
  (try
    (let [decoder (doto (.newDecoder charset)
                    (.onMalformedInput CodingErrorAction/REPORT)
                    (.onUnmappableCharacter CodingErrorAction/REPORT))]
      (str (.decode decoder (ByteBuffer/wrap bytes))))
    (catch CharacterCodingException _ (fail! :query-source/invalid :fetch))))

(defn- scalar [^ResultSet result index type {:keys [encoding]}]
  (let [x (.getObject result (int index))]
    (case type
      :long (do (ensure! (int? x) :fetch) (long x))
      :double (do (ensure! (instance? Double x) :fetch) x)
      (:string :bytes) (do (when (nil? x) (fail! :query-source/limit :fetch))
                           (ensure! (bytes? x) :fetch)
                           (if (= :string type) (decode-text x (get encodings encoding)) x)))))

(def engine
  {:provider :sqlite :domain-tag :sqlite/table :label "SQLite"
   :key-types #{:long :string :bytes} :logical-type logical-type
   :catalog-keys [:encoding :strict? :rowid-key?]
   :connect! connect! :catalog! catalog! :verify! verify! :projection projection :scalar scalar})
