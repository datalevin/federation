(ns datalevin.federation.jsonl
  "Verified, disk-backed snapshots of UTF-8 JSON object exports."
  (:require
   [datalevin.federation.file :as file]
   [datalevin.federation.file.format :as format])
  (:import
   [com.fasterxml.jackson.core JsonFactory JsonFactory$Feature JsonParser
    JsonToken StreamReadConstraints]
   [com.fasterxml.jackson.core.exc StreamConstraintsException]
   [java.io IOException]
   [java.math BigInteger]))

(set! *warn-on-reflection* true)

(defn- read-value!
  [^JsonParser parser check!]
  (check!)
  (condp identical? (.currentToken parser)
    JsonToken/START_OBJECT
    (loop [fields (transient {})]
      (let [token (.nextToken parser)]
        (if (identical? token JsonToken/END_OBJECT)
          (persistent! fields)
          (do (when-not (identical? token JsonToken/FIELD_NAME)
                (format/fail! :query-source/invalid :values))
              (let [k (.currentName parser)]
                (when (contains? fields k)
                  (format/fail! :query-source/invalid :values))
                (.nextToken parser)
                (recur (assoc! fields k (read-value! parser check!))))))))
    JsonToken/START_ARRAY
    (loop [items (transient [])]
      (if (identical? (.nextToken parser) JsonToken/END_ARRAY)
        (persistent! items)
        (recur (conj! items (read-value! parser check!)))))
    JsonToken/VALUE_STRING (.getText parser)
    JsonToken/VALUE_NUMBER_INT (let [n (.getNumberValue parser)]
                                 (if (instance? BigInteger n) n (long n)))
    JsonToken/VALUE_NUMBER_FLOAT (.getDecimalValue parser)
    JsonToken/VALUE_TRUE true
    JsonToken/VALUE_FALSE false
    JsonToken/VALUE_NULL nil
    (format/fail! :query-source/invalid :values)))

(defn- read-object!
  [^JsonFactory factory ^String text check!]
  (try (with-open [parser (.createParser factory text)]
         (when-not (identical? JsonToken/START_OBJECT (.nextToken parser))
           (format/fail! :query-source/invalid :values))
         (let [object (read-value! parser check!)]
           (when (some? (.nextToken parser))
             (format/fail! :query-source/invalid :values))
           object))
       (catch StreamConstraintsException _
         (format/fail! :query-source/limit :values))
       (catch IOException _ (format/fail! :query-source/invalid :values))
       (catch NumberFormatException _
         (format/fail! :query-source/invalid :values))))

(defn- reader
  [input {:keys [max-record-bytes max-depth] :as limits} check! on-read]
  (let [constraints (-> (StreamReadConstraints/builder)
                        (.maxNestingDepth (int max-depth))
                        (.maxStringLength (int max-record-bytes))
                        (.maxNameLength (int max-record-bytes))
                        .build)
        factory     (-> (JsonFactory/builder)
                        (.disable JsonFactory$Feature/CANONICALIZE_FIELD_NAMES)
                        (.streamReadConstraints constraints)
                        .build)]
    (format/line-reader
      input
      limits
      check!
      on-read
      #(read-object! factory (format/decode-utf8 %1 %2) check!))))

(defn- validate-attribute!
  [_ {:keys [extraction conversion]}]
  (let [[operation field] (:expression extraction)]
    (when-not (and (= {:version 1} conversion)
                   (case operation
                     :field (string? field)
                     :path (every? string? field)))
      (format/fail! :query-source/invalid :descriptor))))

(def ^:private adapter
  {:format :json-lines/v1
   :reader reader
   :validate-attribute! validate-attribute!
   :scan-label "Pinned JSON Lines export scan"})

(defn manifest
  "Inspect a JSONL file containing one JSON object per physical line."
  ([path export-id] (manifest path export-id {}))
  ([path export-id options] (file/manifest path export-id options adapter)))

(defn accept-mapping
  "Accept field and nested path mappings with string keys and explicit types."
  [declaration export]
  (file/accept-mapping declaration export adapter))

(defn source
  "Create a JSONL source using the same runtime profile as an EDN Lines source."
  [accepted profile]
  (file/source accepted profile adapter))
