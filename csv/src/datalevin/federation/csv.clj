(ns datalevin.federation.csv
  "Verified, disk-backed snapshots of headered UTF-8 CSV exports."
  (:require
   [clojure.string :as str]
   [datalevin.federation.file :as file]
   [datalevin.federation.file.format :as format])
  (:import
   [java.io BufferedInputStream]
   [java.math BigDecimal BigInteger]
   [java.time Instant DateTimeException]
   [java.util Date UUID]))

(set! *warn-on-reflection* true)

(defn- read-record!
  [^BufferedInputStream input ^bytes field maximum check!]
  (loop [fields (transient [])
         length 0
         size   0
         state  :start]
    (when (zero? (bit-and size 255)) (check!))
    (let [b (.read input)]
      (cond (= b -1)
            (cond (= state :quoted) (format/fail! :query-source/invalid :values)
                  (zero? size) nil
                  :else (persistent! (conj! fields
                                            (format/decode-utf8 field length))))
            (and (not= state :quoted)
                 (or (= b 10) (= b 13)))
            (do (when (and (= b 13)
                           (not= 10 (.read input)))
                  (format/fail! :query-source/invalid :values))
                (persistent! (conj! fields (format/decode-utf8 field length))))
            (= size (long maximum)) (format/fail! :query-source/limit :values)
            (= state :quoted)
            (if (= b 34)
              (recur fields length (inc size) :closed-quote)
              (do (aset-byte field length (unchecked-byte b))
                  (recur fields (inc length) (inc size) :quoted)))
            (= b 44) (recur (conj! fields (format/decode-utf8 field length))
                            0
                            (inc size)
                            :start)
            (= b 34) (case state
                       :start (recur fields length (inc size) :quoted)
                       :closed-quote
                       (do (aset-byte field length (unchecked-byte b))
                           (recur fields (inc length) (inc size) :quoted))
                       (format/fail! :query-source/invalid :values))
            (= state :closed-quote) (format/fail! :query-source/invalid :values)
            :else (do (aset-byte field length (unchecked-byte b))
                      (recur fields (inc length) (inc size) :plain))))))

(defn- valid-header?
  [header]
  (and (vector? header)
       (seq header)
       (every? #(and (string? %)
                     (not (str/blank? %)))
               header)
       (= (count header) (count (set header)))))

(defn- reader
  [input {:keys [max-record-bytes]} check! on-read]
  (let [buffered (format/buffered-input input on-read)
        field    (byte-array (int max-record-bytes))
        read!    #(read-record! buffered field max-record-bytes check!)]
    (check!)
    (.mark buffered 3)
    (when-not (and (= 239 (.read buffered))
                   (= 187 (.read buffered))
                   (= 191 (.read buffered)))
      (.reset buffered))
    (let [header (read!)]
      (when-not (valid-header? header)
        (format/fail! :query-source/invalid :values))
      {:metadata {:columns header}
       :read! (fn []
                (when-let [fields (read!)]
                  (when-not (= (count header) (count fields))
                    (format/fail! :query-source/invalid :values))
                  (zipmap header fields)))})))

(def ^:private types
  #{:string :long :bigint :bigdec :double :float :boolean :uuid :instant})

(defn- validate-attribute!
  [{:keys [columns]} {:keys [extraction conversion cardinality type]}]
  (let [[operation field] (:expression extraction)]
    (when-not (and (= :field operation)
                   (string? field)
                   (some #{field} columns)
                   (= :one cardinality)
                   (= :value (:shape extraction))
                   (types type)
                   (or (#{{:version 1} {:version 1 :empty :absent}} conversion)
                       (and (= :string type)
                            (= {:version 1 :empty :keep} conversion))))
      (format/fail! :query-source/invalid :descriptor))))

(defn- convert-cell
  [{:keys [type conversion]} ^String cell]
  (when (and cell
             (or (not (.isEmpty cell)) (= :keep (:empty conversion))))
    (try (case type
           :string cell
           :long (Long/parseLong cell)
           :bigint (BigInteger. cell)
           :bigdec (BigDecimal. cell)
           :double (let [v (.doubleValue (BigDecimal. cell))]
                     (if (Double/isFinite v)
                       v
                       (format/fail! :query-source/invalid :values)))
           :float (let [v (.floatValue (BigDecimal. cell))]
                    (if (Float/isFinite v)
                      v
                      (format/fail! :query-source/invalid :values)))
           :boolean (case cell
                      "true" true
                      "false" false
                      (format/fail! :query-source/invalid :values))
           :uuid (UUID/fromString cell)
           :instant (Date/from (Instant/parse cell)))
         (catch IllegalArgumentException _
           (format/fail! :query-source/invalid :values))
         (catch DateTimeException _
           (format/fail! :query-source/invalid :values)))))

(def ^:private adapter
  {:format :csv/v1
   :reader reader
   :manifest-fields {:columns valid-header?}
   :validate-attribute! validate-attribute!
   :convert convert-cell
   :scan-label "Pinned CSV export scan"})

(defn manifest
  "Inspect a CSV file. The manifest records the column names and data-row count.
  Options include :max-bytes, :max-record-bytes, and :check-active!."
  ([path export-id] (manifest path export-id {}))
  ([path export-id options] (file/manifest path export-id options adapter)))

(defn accept-mapping
  "Accept scalar [:field \"column\"] mappings with explicit logical types."
  [declaration export]
  (file/accept-mapping declaration export adapter))

(defn source
  "Create a CSV source using the same runtime profile as an EDN Lines source."
  [accepted profile]
  (file/source accepted profile adapter))
