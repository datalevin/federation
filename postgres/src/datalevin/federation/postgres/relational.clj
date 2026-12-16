(ns datalevin.federation.postgres.relational
  "Exact SQL delegation for flat, single-snapshot joins and aggregates."
  (:require
   [clojure.string :as str]
   [datalevin.federation.entity-ref :as ref]
   [datalevin.federation.postgres.jdbc :as jdbc]
   [datalevin.federation.postgres.mapping :as pm]
   [datalevin.federation.postgres.plan :as plan]
   [datalevin.federation.postgres.presence :as presence]
   [datalevin.federation.postgres.summary :as summary]
   [datalevin.query.source.value :as value])
  (:import
   [java.math BigDecimal]
   [java.nio.charset StandardCharsets]
   [java.sql ResultSet]))

(defn- unsupported!
  []
  (throw (ex-info "Relational shape requires core execution"
                  {::unsupported true})))
(defn- require! [ok] (when-not ok (unsupported!)))
(defn- conjunction
  [xs]
  (if (seq xs) (str/join " AND " (map #(str "(" % ")") xs)) "TRUE"))
(defn- text-column
  [sql type]
  (if (#{"text" "varchar"} type) (str sql " COLLATE pg_catalog.\"C\"") sql))
(defn- text-value?
  [x]
  (and (string? x)
       (not (str/includes? x "\u0000"))
       (.canEncode (.newEncoder StandardCharsets/UTF_8) ^String x)))

(defn- expression
  [accepted alias columns type shape]
  (let [types (mapv #(pm/storage-type (get-in accepted
                                              [:requirements :columns %]))
                    columns)]
    ;; A double column is only projected: SQL equality, DISTINCT and
    ;; grouping merge NaNs and both zeros, which native equality keeps
    ;; apart, so the statement admits no comparison of it (see keyed?).
    (require! (or (every? #{"int2" "int4" "int8" "bool" "uuid" "text"
                            "varchar" "bytea" "numeric" "timestamptz" "date"
                            "timestamp"}
                          types)
                  (= ["float8"] types)))
    {:floating? (= ["float8"] types)
     :sql
     (mapv #(text-column (str alias "." (jdbc/identifier %1)) %2) columns types)

     :raw-sql (mapv #(str alias "." (jdbc/identifier %)) columns)
     :types types
     :type type
     :shape shape
     :aliases #{alias}
     :modifier (when (= 1 (count columns))
                 (get-in accepted
                         [:requirements :columns (first columns) :modifier]))}))

(defn- decimal-expressions
  "Exact, bounded arithmetic on fixed-scale NUMERIC operands. Integer-only
  evaluation stays with the host, including its checked overflow semantics."
  [vars calculations]
  (require! (<= (count calculations) 8))
  (reduce
    (fn [vars {:keys [variable operator args]}]
      (let [oper     ({:+ "+" :- "-" :* "*"} operator)
            operands (mapv (fn [[tag x]]
                             (case tag
                               :var
                               (let [v        (vars x)
                                     modifier (:modifier v)
                                     n        (or (:decimal-bound v)
                                                  (when (and (= ["numeric"]
                                                                (:types v))
                                                             (int? modifier)
                                                             (>= modifier 4))
                                                    ;; PostgreSQL's scale is
                                                    ;; signed and eleven
                                                    ;; bits wide.
                                                    (let [m     (- modifier 4)
                                                          scale (bit-and m
                                                                         2047)]
                                                      (+ (bit-shift-right m 16)
                                                         (abs (if (> scale 1023)
                                                                (- scale 2048)
                                                                scale))))))]
                                 (require! (and n
                                                (= :scalar (:shape v))))
                                 [(first (:sql v)) n])
                               :const (do (require! (int? x))
                                          [(str "(" (long x) ")::numeric") 20])
                               (unsupported!)))
                           args)
            limit    (inc (reduce + (map second operands)))]
        (require! (and oper
                       (= 2 (count args))
                       (nil? (vars variable))
                       (some #(= :var (first %)) args)
                       (<= limit 1000)))
        (assoc vars
               variable
               {:shape :scalar
                :type :bigdec
                :types ["numeric"]
                :sql [(str "("
                           (ffirst operands)
                           " "
                           oper
                           " "
                           (first (second operands))
                           ")")]
                :decimal-bound limit})))
    vars
    calculations))

(def ^:private temporal-types
  #{"date" "timestamp" "time" "timetz" "timestamptz" "interval"})

(defn- compatible-storage-types?
  "Whether SQL comparison of two storage types matches core comparison.
  Calendar types share the :data logical type but decode to distinct Java
  representations, so they are compatible only within the same type."
  [type other]
  (if (or (temporal-types type)
          (temporal-types other))
    (= type other)
    (= (pm/types type) (pm/types other))))

(defn- equivalent
  [a b strict?]
  (require! (and (= (:type a) (:type b))
                 (= (:shape a) (:shape b))
                 (= (count (:sql a)) (count (:sql b)))))
  (conjunction
    (mapcat (fn [x y type other]
              ;; PostgreSQL coerces other calendar types to timestamp in
              ;; SQL. Datalevin equality keeps their Java representations
              ;; distinct.
              (require! (compatible-storage-types? type other))
              (cond-> [(str x " = " y)]
                (and strict?
                     (= type "numeric"))
                (conj (str (or (get (:scales a)
                                    (.indexOf ^java.util.List (:sql a) x))
                               (str "scale(" x ")"))
                           " = "
                           (or (get (:scales b)
                                    (.indexOf ^java.util.List (:sql b) y))
                               (str "scale(" y ")"))))))
      (:sql a)
      (:sql b)
      (:types a)
      (:types b))))

(defn- literal
  [expr x strict?]
  (let [xs (case (:shape expr)
             :ref (do (require! (and (ref/entity-ref? x)
                                     (value/matches-type? (:type expr) x)))
                      (ref/key-tuple x))
             :tuple (do (require! (vector? x)) x)
             :scalar [x])]
    (require! (= (count xs) (count (:sql expr))))
    (let [filters
          (mapv (fn [sql type x]
                  (let [filter (or (plan/comparison-filter type sql := x)
                                   (when (case type
                                           ("text" "varchar") (text-value? x)
                                           "uuid" (uuid? x)
                                           "bool" (boolean? x)
                                           "bytea" (bytes? x)
                                           false)
                                     [(str sql " = ?::" type) [x]]))]
                    (require! filter)
                    (if (and strict?
                             (= type "numeric"))
                      [(str "(" (first filter)
                            ") AND " (or (first (:scales expr))
                                         (str "scale(" sql ")"))
                            " = " (.scale ^BigDecimal x)) (second filter)]
                      filter)))
                (:sql expr)
                (:types expr)
                xs)]
      [(conjunction (map first filters)) (vec (mapcat second filters))])))

(defn- predicate-filter
  [variables {:keys [operator args]}]
  (cond (= :like-any operator) (let [[[tag v] [other patterns]] args
                                     expr (variables v)]
                                 (require! (and (= 2 (count args))
                                                (= tag :var)
                                                (= other :const)
                                                (= :scalar (:shape expr))
                                                (= 1 (count (:sql expr)))))
                                 (or (plan/like-any-filter
                                       (first (:types expr))
                                       (str "(" (first (:sql expr)) ")")
                                       patterns)
                                     (unsupported!)))
        (#{:like :not-like} operator)
        (let [[[tag v] [other pattern]] args
              expr (variables v)]
          (require! (and (= 2 (count args))
                         (= tag :var)
                         (= other :const)
                         (= :scalar (:shape expr))
                         (= 1 (count (:sql expr)))))
          (or (plan/like-filter (first (:types expr))
                                (str "(" (first (:sql expr)) ")")
                                operator
                                pattern)
              (unsupported!)))
        (#{:in :not-in} operator)
        (let [[[tag v] [other xs]] args
              expr      (variables v)
              storage   (first (:types expr))
              integral? (#{"int2" "int4" "int8"} storage)
              parameter (if integral? "?::int8" "?::text")]
          (require! (and (= tag :var)
                         (= other :const)
                         (= :scalar (:shape expr))
                         (or integral? (#{"text" "varchar"} storage))
                         (or (sequential? xs) (set? xs))
                         (<= (count xs) (if integral? 8192 256))
                         (every? #(or (nil? %)
                                      (if integral? (int? %) (text-value? %)))
                                 xs)))
          (let [xs (vec (sort (distinct (remove nil? xs))))]
            [(if (empty? xs)
               (if (= operator :in) "FALSE" "TRUE")
               (str (first (:sql expr))
                    (if (= operator :in) " IN (" " NOT IN (")
                    (str/join "," (repeat (count xs) parameter))
                    ")")) xs]))
        :else
        (let [[a b] args
              [a b operator] (if (= :const (first a))
                               [b a (plan/reverse-operator operator)]
                               [a b operator])
              expr  (variables (second a))]
          (require! (and (= :var (first a))
                         expr
                         (plan/operators operator)))
          (if (= :const (first b))
            (if (#{:= :not=} operator)
              (let [[sql params] (literal expr (second b) false)]
                [(if (= operator :not=) (str "NOT (" sql ")") sql) params])
              (do (require! (= 1 (count (:sql expr))))
                  (or (when (and (= ["date"] (:types expr))
                                 (instance? java.time.LocalDate (second b))
                                 (<= 1
                                     (.getYear ^java.time.LocalDate (second b))
                                     9999))
                        [(str (first (:sql expr))
                              " "
                              (plan/operators operator)
                              " ?::date") [(second b)]])
                      (plan/comparison-filter (first (:types expr))
                                              (first (:sql expr))
                                              operator
                                              (second b))
                      (unsupported!))))
            (let [other (variables (second b))]
              (require! (and (= :var (first b))
                             other))
              (if (#{:= :not=} operator)
                (let [sql (equivalent expr other false)]
                  [(if (= operator :not=) (str "NOT (" sql ")") sql) []])
                (do (require! (and (= (:type expr) (:type other))
                                   (= 1 (count (:sql expr)))
                                   (= 1 (count (:sql other)))
                                   (compatible-storage-types?
                                     (first (:types expr))
                                     (first (:types other)))
                                   (every? #{"int2" "int4" "int8" "numeric"
                                             "timestamptz" "date"}
                                           (concat (:types expr)
                                                   (:types other)))))
                    [(str (first (:sql expr))
                          " " (plan/operators operator)
                          " " (first (:sql other))) []])))))))

(defn- condition-filter
  [variables clause]
  (let [remaining (volatile! 128)]
    (letfn [(emit [{:keys [kind operator clauses] :as clause} depth]
                  (require! (and (<= depth 16)
                                 (not (neg? (vswap! remaining dec)))))
                  (if (= :boolean kind)
                    (do (require! (and (#{:and :or} operator)
                                       (vector? clauses)
                                       (<= (count clauses)
                                           (if (= :or operator) 32 128))))
                        (let [filters (mapv #(emit % (inc depth)) clauses)]
                          [(if (empty? filters)
                             (if (= :and operator) "TRUE" "FALSE")
                             (str/join (if (= :and operator) " AND " " OR ")
                                       (map #(str "(" (first %) ")") filters)))
                           (vec (mapcat second filters))]))
                    (do (require! (= :predicate kind))
                        (predicate-filter variables clause))))]
           (emit clause 0))))

(defn- nonnegative?
  [variable predicates]
  (some (fn [{:keys [operator args]}]
          (let [[a b]    args
                [a b op] (if (= :const (first a))
                           [b a (plan/reverse-operator operator)]
                           [a b operator])]
            (and (= [:var variable] a)
                 (= :const (first b))
                 (int? (second b))
                 (#{:> :>=} op)
                 (not (neg? (second b))))))
        predicates))

(defn- aggregate
  [find expr fields predicates]
  (let [{:keys [operator variable]} find
        type  (first (:types expr))
        field (first fields)]
    (case operator
      :count {:sql ["count(*)"]
              :types ["int8"]
              :shape :scalar
              :type :long
              :count? true}
      :count-distinct {:sql [(str "count(DISTINCT "
                                  (if (= 1 (count fields))
                                    field
                                    (str "ROW(" (str/join ", " fields) ")"))
                                  ")")]
                       :types ["int8"]
                       :shape :scalar
                       :type :long
                       :count? true}
      :sum (do (require! (and (= 1 (count fields))
                              (or (= type "numeric")
                                  (and (#{"int2" "int4" "int8"} type)
                                       (nonnegative? variable predicates)))))
               {:sql [(str "sum(" field
                           ")" (when (not= type "numeric") "::int8"))]
                :types [(if (= type "numeric") "numeric" "int8")]
                :shape :scalar
                :type :data})
      (:min :max) (do (require!
                        (and (= 1 (count fields))
                             (or (and (:native-extremum? expr)
                                      (#{"text" "varchar"} type))
                                 (#{"int2" "int4" "int8" "timestamptz"} type)
                                 (and (= type "numeric")
                                      (integer? (:modifier expr))
                                      (not (neg? (long (:modifier expr))))))))
                      {:sql [(str (name operator) "(" field ")")]
                       :types [type]
                       :shape :scalar
                       :type :data})
      (unsupported!))))

(def ^:private input-types
  {:long "int8"
   :string "text"
   :bigdec "numeric"
   :uuid "uuid"
   :boolean "bool"
   :bytes "bytea"})

(defn- input-expression
  [column i]
  (let [type      (:type column)
        nominal?  (and (map? type)
                       (= :custom (:kind type)))
        _         (when nominal? (require! (= ref/type-name (:name type))))
        key-types (if nominal?
                    (try (get-in (ref/validate-type! type)
                                 [:parameters :key-types])
                         (catch Exception _ (unsupported!)))
                    [type])
        types     (mapv input-types key-types)
        _         (require! (and (every? some? types)
                                 (or (not nominal?)
                                     (not-any? #{:bigdec} key-types))))
        names     (mapv #(str "k" i "_" %) (range (count types)))]
    (cond-> {:sql (mapv text-column (map #(str "b." %) names) types)
             :types types
             :type type
             :shape (if nominal? :ref :scalar)
             :input-names names
             :key-types key-types}
      (= type :bigdec) (assoc :scales [(str "b.s" i)]
                              :scale-name (str "s" i)))))

(defn- default-input
  [type]
  (case type
    :long 0
    :string ""
    :bigdec 0M
    :uuid (java.util.UUID. 0 0)
    :boolean false
    :bytes (byte-array 0)))

(defn- valid-input?
  [column expression x]
  (and (value/matches-type? (:type column) x)
       (every? true?
               (map (fn [type x]
                      (case type
                        :string (text-value? x)
                        :bigdec (boolean (plan/comparison-filter "numeric" "x"
                                                                 := x))
                        true))
                    (:key-types expression)
                    (if (= :ref (:shape expression)) (ref/key-tuple x) [x])))))

(def max-input-bindings
  "Key rows in one fragment statement; parameters bound it further."
  8192)

(def max-input-bytes
  "Charged bytes of one fragment statement's key rows, enough for the most
  rows of short keys."
  16777216)

(defn- input-relation
  [request]
  (when-let [columns (:inputs request)]
    (require! (and (= :relational (:mode request))
                   (vector? columns)
                   (seq columns)
                   (every? #(false? (:nullable? %)) columns)))
    (let [expressions (mapv input-expression columns (range))
          bindings (or (:input-bindings request)
                       [{:binding-id 0
                         :values (mapv (fn [{:keys [type shape key-types]}]
                                         (if (= shape :ref)
                                           (ref/entity-ref type
                                                           (mapv default-input
                                                                 key-types))
                                           (default-input type)))
                                       expressions)}])
          _ (require! (<= 1 (count bindings) max-input-bindings))
          params (atom [])
          names (mapcat #(cond-> (:input-names %)
                           (:scale-name %) (conj (:scale-name %)))
                  expressions)
          rows
          (mapv (fn [{:keys [values]}]
                  (require! (= (count values) (count columns)))
                  (let [valid? (every?
                                 true?
                                 (map valid-input? columns expressions values))
                        fields (mapcat (fn [{:keys [shape types scale-name
                                                    key-types]} x]
                                         (let [xs (if valid?
                                                    (if (= shape :ref)
                                                      (ref/key-tuple x)
                                                      [x])
                                                    (mapv (constantly nil)
                                                          key-types))]
                                           (doseq [x xs] (swap! params conj x))
                                           (cond-> (mapv #(str "?::" %) types)
                                             scale-name
                                             (conj (str (if valid?
                                                          (.scale ^BigDecimal x)
                                                          0))))))
                                 expressions
                                 values)]
                    (str "("
                         (if valid? "TRUE" "FALSE")
                         ","
                         (str/join "," fields)
                         ")")))
                bindings)]
      {:sql (str "(VALUES "
                 (str/join "," rows)
                 ") AS b(ok,"
                 (str/join "," names)
                 ")")
       :params @params
       :variables
       (into {}
             (map (fn [c expr]
                    [(:variable c)
                     (assoc (dissoc expr :input-names :key-types :scale-name)
                            :input?
                            true)])
                  columns
                  expressions))})))

(defn- window-sql
  [window outputs output-fields max-row-bytes]
  (let
    [{:keys [order limit offset]} window
     _ (require! (and (= #{:order :limit :offset} (set (keys window)))
                      (vector? order)
                      (integer? limit)
                      (<= 1 limit Long/MAX_VALUE)
                      (integer? offset)
                      (<= 0 offset Long/MAX_VALUE)))
     fields
     (mapv
       (fn [[start output]]
         (subvec output-fields start (+ start (count (:types output)))))
       (map vector (reductions + 0 (map #(count (:types %)) outputs)) outputs))

     requested (mapcat (fn [{:keys [column direction] :as entry}]
                         (require! (and (= #{:column :direction}
                                           (set (keys entry)))
                                        (integer? column)
                                        (<= 0 column)
                                        (< column (count outputs))
                                        (#{:asc :desc} direction)))
                         (let [output (nth outputs column)]
                           ;; Java String order uses UTF-16, UUID order
                           ;; uses signed halves, and nominal references
                           ;; have an encoded comparator. Leave those
                           ;; orders in core.
                           (require! (and (= :scalar (:shape output))
                                          (#{"int2" "int4" "int8" "numeric"
                                             "bool" "timestamptz"}
                                           (first (:types output)))))
                           [(str (first (nth fields column))
                                 (if (= :asc direction)
                                   " ASC NULLS FIRST"
                                   " DESC NULLS LAST"))]))
                 order)
     _ (require! (every? #(or (not= :ref (:shape %))
                              (every? #{"int2" "int4" "int8" "uuid"
                                        "timestamptz"}
                                      (:types %)))
                         outputs))
     scales (vec (keep (fn [[field type]]
                         (when (= type "numeric") (str "scale(" field ")")))
                       (map vector output-fields (mapcat :types outputs))))
     scale-names (mapv #(str "w" %) (range (count scales)))
     projection (concat output-fields
                        (map #(str %1 " AS " %2) scales scale-names))
     size (str/join " + "
                    (map #(str "COALESCE(octet_length(" % "::text)::bigint,0)")
                         output-fields))
     overflow (keep (fn [[field type]]
                      (when (= type "int8")
                        (str field
                             " < -9223372036854775808::numeric OR "
                             field
                             " > 9223372036854775807::numeric")))
                    (map vector output-fields (mapcat :types outputs)))
     invalid (str/join " OR " (cons "invalid" overflow))
     flags ["g.oversized" "g.invalid"]
     safe "NOT g.oversized AND NOT g.invalid"
     ;; Validate the full result, including conversion/size failures
     ;; outside the selected window. PostgreSQL owns
     ;; sorting/materialization/spill; only the final distinct window
     ;; crosses the adapter boundary.
     sql
     (str
       ", window_guard AS (SELECT COALESCE(bool_or(oversized OR ("
       size
       ") > "
       (long max-row-bytes)
       "),FALSE) AS oversized, COALESCE(bool_or("
       invalid
       "),FALSE) AS invalid FROM result), "
       "window_rows AS (SELECT DISTINCT "
       (str/join ", " projection)
       " FROM result), "
       "selected AS (SELECT * FROM window_rows ORDER BY "
       (str/join ", " (concat requested output-fields scale-names))
       " LIMIT ?::bigint OFFSET ?::bigint) SELECT "
       (str/join ", "
                 (concat flags
                         (map #(str "CASE WHEN " safe " THEN " % " END")
                              output-fields)))
       " FROM selected CROSS JOIN window_guard AS g UNION ALL SELECT "
       (str/join ", " (concat flags (repeat (count output-fields) "NULL")))
       (str " FROM window_guard AS g WHERE (g.oversized OR g.invalid) AND NOT "
            "EXISTS (SELECT 1 FROM selected)"))]
    {:sql sql :params [(long limit) (long offset)]}))

(def ^:private max-anti-values 65536)

(defn- anti-kind
  "How values compare with a column of this type, exactly as Datalevin
  compares them, or nil."
  [type]
  (case type
    ("text" "varchar") {:kind :text :cast "text"}
    "int2" {:kind :long :cast "int2" :min Short/MIN_VALUE :max Short/MAX_VALUE}
    "int4" {:kind :long :cast "int4"
            :min Integer/MIN_VALUE :max Integer/MAX_VALUE}
    "int8" {:kind :long :cast "int8" :min Long/MIN_VALUE :max Long/MAX_VALUE}
    "uuid" {:kind :uuid :cast "uuid"}
    "bool" {:kind :bool :cast "bool"}
    nil))

(defn- anti-value?
  [{:keys [kind min max]} x]
  (case kind
    :text (string? x)
    :long (and (instance? Long x) (<= (long min) (long x) (long max)))
    :uuid (uuid? x)
    :bool (boolean? x)))

(defn- certain-value?
  "Whether Datalevin's equality of x with this column's values is known:
  either x is a value of the column's kind, or it can equal none of them."
  [{:keys [kind]} x]
  (case kind
    :text (or (string? x) (not (instance? CharSequence x)))
    :long (or (instance? Long x)
              (not (or (number? x) (instance? Character x))))
    :uuid true
    :bool true))

(defn- anti-array
  "A PostgreSQL array literal of the values."
  [{:keys [kind]} values]
  (str "{"
       (str/join ","
                 (map (fn [x]
                        (case kind
                          :text (str "\""
                                     (-> ^String x
                                         (str/replace "\\" "\\\\")
                                         (str/replace "\"" "\\\""))
                                     "\"")
                          :bool (if x "t" "f")
                          (str x)))
                      values))
       "}"))

(defn- table-sql
  [{:keys [alias accepted]}]
  (str "ONLY " (jdbc/relation (get-in accepted [:requirements :table]))
       " AS " alias))

(defn- dependent-lookups
  "Order the tables by reachable equalities. Decline disconnected graphs."
  [tables edges]
  (loop [pending (vec tables)
         known   #{}
         lookups []]
    (if (empty? pending)
      lookups
      (let [ready? (fn [{:keys [alias]}]
                     (some #(and ((:aliases %) alias)
                                 (every? (conj known alias) (:aliases %))
                                 (or (:input? %)
                                     (seq (filter known (:aliases %)))))
                           edges))
            table  (first (filter ready? pending))]
        (require! table)
        (let [alias      (:alias table)
              available  (conj known alias)
              conditions (map :sql
                              (filter #(and ((:aliases %) alias)
                                            (every? available (:aliases %)))
                                      edges))]
          (recur (filterv #(not= alias (:alias %)) pending)
                 available
                 (conj lookups [table conditions])))))))

(defn- keyed-lookup
  [[{:keys [alias columns] :as table} conditions]]
  ;; OFFSET 0 fences the lookup. The outer query retains every semantic
  ;; check.
  (str "LATERAL (SELECT "
       (str/join ", " (map #(str alias "." (jdbc/identifier %)) (sort columns)))
       " FROM " (table-sql table)
       " WHERE " (conjunction conditions)
       " OFFSET 0) AS " alias))

(defn- protected-prefix-from
  [tables input [{:keys [alias columns]} :as lookup]]
  ;; b.* carries the input ordinal, validity flag, typed keys and decimal
  ;; scales. Prefix columns get their own names, even when a source column
  ;; is named "ok".
  (let [columns (map jdbc/identifier (sort columns))
        fields  (map-indexed (fn [i column] [(str "p" i) column]) columns)
        select  (map (fn [[field column]] (str alias "." column " AS " field))
                     fields)
        restore (map (fn [[field column]] (str "b." field " AS " column))
                     fields)
        cte     (str "dtlv_restricted AS MATERIALIZED (SELECT b.*, "
                     (str/join ", " select)
                     " FROM "
                     (:sql input)
                     " CROSS JOIN "
                     (keyed-lookup lookup)
                     ")")
        prefix  (str "dtlv_restricted AS b CROSS JOIN LATERAL (SELECT "
                     (str/join ", " restore)
                     ") AS " alias)]
    {:cte cte
     :from (str/join ", "
                     (cons prefix
                           (map table-sql
                                (remove #(= alias (:alias %)) tables))))}))

(defn- bound-from
  [tables input edges mode]
  (require! input)
  (let [lookups (dependent-lookups tables edges)]
    (if (and (= :protected-prefix mode)
             (next lookups)
             (= 1
                (count
                  (into #{} (comp (filter :input?) (mapcat :aliases)) edges))))
      (protected-prefix-from tables input (first lookups))
      {:from (str/join " CROSS JOIN "
                       (cons (:sql input) (map keyed-lookup lookups)))})))

(defn- fanout-query
  [key-field tables state from conditions params predicates filters variables]
  ;; Each subquery emits counts for keys with at least one witness. Zeroes
  ;; contribute nothing to either moment and the coordinator knows the
  ;; domain.
  (let [domain           (second (second (:args (peek predicates))))
        grouped          (fn [field from where]
                           (str "SELECT count(*)::float8 AS n FROM " from
                                " WHERE " where
                                " GROUP BY " field))
        joined           [{:kind :joined}
                          (grouped key-field from (conjunction conditions))
                          params]
        lookup           (for [t     tables
                               field (distinct (get-in state
                                                       [:key-columns
                                                        (:alias t)]))]
                           [{:kind :lookup :source-symbol (:source-symbol t)}
                            (grouped field
                                     (table-sql t)
                                     (str field
                                          " IN ("
                                          (str/join ","
                                                    (repeat (count domain) "?"))
                                          ")")) domain])
        ;; Price qualifying the key at its identity table before expanding
        ;; a nonunique foreign key. Retain the other side's presence and
        ;; joins.
        identity-aliases (set (for [t     tables
                                    :let  [ks (pm/key-columns (:accepted t))]
                                    :when (and (= 1 (count ks))
                                               (some #{(str (:alias t)
                                                            "."
                                                            (jdbc/identifier
                                                              (first ks)))}
                                                     (get-in state
                                                             [:key-columns
                                                              (:alias t)])))]
                                (:alias t)))
        early            (filterv (fn [[p _]]
                                    (let [vars (keep (fn [[tag v]]
                                                       (when (= tag :var) v))
                                                     (:args p))]
                                      (and (seq vars)
                                           (every? #(every? identity-aliases
                                                            (:aliases (variables
                                                                        %)))
                                                   vars))))
                                  (map vector (pop predicates) (pop filters)))
        prefix           (when (< 0 (count early) (dec (count filters)))
                           (let [restricted (conj (mapv second early)
                                                  (peek filters))]
                             [{:kind :filtered-join
                               :clause-ids (mapv (comp :id first) early)}
                              (grouped key-field
                                       from
                                       (conjunction (into (:conditions state)
                                                          (map first
                                                               restricted))))
                              (into (:params state)
                                    (mapcat second restricted))]))
        stages           (cond-> (into [joined] lookup) prefix (conj prefix))]
    (when (<= (reduce + (map #(count (nth % 2)) stages)) 65535)
      {:sql (str/join " UNION ALL "
                      (map-indexed
                        (fn [i [_ sql]]
                          (str "SELECT "
                               i
                               ",coalesce(sum(n),0),coalesce(sum(n*n),0)"
                               " FROM ("
                               sql
                               ") AS sampled"))
                        stages))
       :params (into [] (mapcat #(nth % 2)) stages)
       :stages (mapv first stages)})))

(declare keyed-existence)

(defn compile-query
  "Return a parameterized exact plan, or nil for a shape whose semantics have
  not been established. Views are accepted mappings indexed by source alias."
  [views request max-row-bytes]
  (try
    (require! (not-any? pm/spooled? (vals views)))
    (require! (and (= :relational (:mode request))
                   (= 1 (:semantics-version request))
                   (seq (:find request))
                   (= (count views) (count (:sources request)))
                   (= (set (keys views))
                      (set (map :symbol (:sources request))))))
    (let
      [input (input-relation request)
       required-patterns (filterv #(= :pattern (:kind %)) (:clauses request))
       optional-patterns (filterv #(= :optional (:kind %)) (:clauses request))
       patterns (into required-patterns optional-patterns)
       _ (require! (<= 1 (count patterns) 32))
       _ (require! (and (every? #(and (integer? (:id %))
                                      (not (neg? (:id %))))
                                patterns)
                        (= (count patterns) (count (set (map :id patterns))))))
       predicates (filterv #(#{:predicate :boolean} (:kind %))
                           (:clauses request))
       absences (filterv #(= :absence (:kind %)) (:clauses request))
       antis (filterv #(= :anti (:kind %)) (:clauses request))
       anti-values (filterv #(= :anti-values (:kind %)) (:clauses request))
       values (filterv #(= :values (:kind %)) (:clauses request))
       _ (require! (= (count (:clauses request))
                      (+ (count patterns)
                         (count predicates)
                         (count absences)
                         (count antis)
                         (count anti-values)
                         (count values))))
       sample-key (:datalevin.query.source/fanout-key request)
       carrier (:datalevin.query.source/integer-reference-key request)
       native-specs (:datalevin.query.source/native-extrema request)
       source-order (zipmap (map :symbol (:sources request)) (range))
       add-pattern
       (fn [{:keys [tables] :as state} {:keys [id kind source-symbol terms]}]
         (let [optional?      (= :optional kind)
               [entity [_ attribute] val] terms
               accepted       (views source-symbol)
               _              (require! (and accepted
                                             (= :const (first (second terms)))
                                             (= 3 (count terms))))
               key            [source-symbol
                               (if (= :ignore (first entity))
                                 [:occurrence id]
                                 entity)]
               alias          (or (get-in tables [key :alias])
                                  (str (:prefix state "r") (count tables)))
               columns        (pm/attribute-columns accepted attribute)
               _              (require!
                                (and (seq columns)
                                     (or (not optional?)
                                         (and (contains? tables key)
                                              (= 1 (count columns))
                                              (= :var (first val))
                                              (nil? (get-in accepted
                                                            [:attributes
                                                             attribute
                                                             :reference]))))))
               attribute-type (if (= attribute
                                     (get-in accepted [:identity :attribute]))
                                (if (= 1 (count columns))
                                  (pm/types (get-in accepted
                                                    [:requirements :columns
                                                     (first columns) :type]))
                                  :data)
                                (or (get-in accepted
                                            [:attributes attribute :reference
                                             :type])
                                    (get-in accepted
                                            [:attributes attribute :type])))
               expressions    [(expression accepted
                                           alias
                                           (pm/key-columns accepted)
                                           (get-in accepted [:identity :type])
                                           :ref)
                               (assoc (expression
                                        accepted
                                        alias
                                        columns
                                        attribute-type
                                        (cond (= :custom
                                                 (:kind attribute-type))
                                              :ref
                                              (> (count columns) 1) :tuple
                                              :else :scalar))
                                      :nullable?
                                      optional?)]
               table          {:alias alias
                               :source-symbol source-symbol
                               :ordinal (get-in tables
                                                [key :ordinal]
                                                [(source-order source-symbol)
                                                 (count tables)])
                               :accepted accepted
                               :columns (into
                                          (get-in tables [key :columns] #{})
                                          (concat (pm/key-columns accepted)
                                                  columns))}
               native-spec    (when (= :var (first val))
                                (get native-specs (second val)))
               state          (if (and native-spec
                                       (= source-symbol (:source native-spec))
                                       (= attribute (:attribute native-spec)))
                                (do (require!
                                      (and (= 1 (count columns))
                                           (#{"text" "varchar"}
                                            (first (:types (second
                                                             expressions))))))
                                    (assoc-in state
                                      [:native-expressions (second val)]
                                      {:sql (:raw-sql (second expressions))
                                       :aliases #{alias}
                                       :collation (get-in accepted
                                                          [:requirements
                                                           :columns
                                                           (first columns)
                                                           :collation])}))
                                state)
               state          (cond-> (assoc-in state [:tables key] table)
                                (not optional?)
                                (update :conditions
                                        into
                                        (map #(str alias
                                                   "."
                                                   (jdbc/identifier %)
                                                   " IS NOT NULL")
                                             columns)))]
           (reduce
             (fn [state [term expr]]
               (case (first term)
                 :ignore state
                 :const (let [_            (require! (not (:floating? expr)))
                              [sql params] (literal expr (second term) false)]
                          (cond-> (-> state
                                      (update :conditions conj sql)
                                      (update :params into params))
                            (not (:nullable? expr))
                            (update :fixed into (:raw-sql expr))))
                 :var
                 (let [v      (second term)
                       before (get-in state [:variables v])
                       _      (require! (not (and before
                                                  (or (:floating? before)
                                                      (:floating? expr)))))
                       state  (if before
                                (let [sql (equivalent before expr true)]
                                  (-> state
                                      (update :conditions conj sql)
                                      (update :nonnull into (:raw-sql before))
                                      (update :nonnull into (:raw-sql expr))
                                      (cond->
                                        (not (or (:nullable? before)
                                                 (:nullable? expr)))
                                        (update :same conj
                                                [(:raw-sql before)
                                                 (:raw-sql expr)]))
                                      (update :edges
                                              conj
                                              {:sql sql
                                               :aliases (into
                                                          (:aliases expr #{})
                                                          (:aliases before))
                                               :input? (boolean (:input?
                                                                  before))})))
                                state)
                       state  (cond-> (assoc-in state
                                        [:variables v]
                                        (or before expr))
                                (and (::estimate? request)
                                     (= v sample-key)
                                     (= 1 (count (:sql expr))))
                                (update-in [:key-columns alias]
                                           (fnil conj [])
                                           (first (:sql expr))))]
                   (if (contains? (:bindings request) v)
                     (let [_ (require! (not (:floating? expr)))
                           [sql params]
                           (literal expr (get-in request [:bindings v]) true)]
                       (cond-> (-> state
                                   (update :conditions conj sql)
                                   (update :params into params))
                         (not (:nullable? expr))
                         (update :fixed into (:raw-sql expr))))
                     state))
                 (unsupported!)))
             state
             (map vector [entity val] expressions))))

       state
       (reduce add-pattern
               {:tables (array-map)
                :nonnull #{}
                :variables (:variables input {})
                :conditions (if input ["b.ok"] [])
                :params (:params input [])}
               patterns)

       state
       (reduce (fn [state {:keys [source-symbol terms]}]
                 (let [[entity [tag attribute] val] terms
                       key [source-symbol entity]
                       {:keys [alias accepted]} (get-in state [:tables key])
                       columns (when accepted
                                 (pm/attribute-columns accepted attribute))]
                   ;; Scalar NULL is precisely the accepted mapping's
                   ;; absent fact. Composite mappings remain with the
                   ;; complete core lookup.
                   (require! (and alias
                                  (= :const tag)
                                  (= [:ignore] val)
                                  (= 3 (count terms))
                                  (= 1 (count columns))))
                   (-> state
                       (update-in [:tables key :columns] into columns)
                       (update :conditions
                               conj
                               (str alias
                                    "."
                                    (jdbc/identifier (first columns))
                                    " IS NULL")))))
               state
               absences)

       ;; A negation over facts is NOT EXISTS over its own tables. The body
       ;; joins the outer row through the variables they share, with the
       ;; same equality the outer joins use.
       state
       (reduce
         (fn [state [k {:keys [clauses]}]]
           (let [outer (:variables state)
                 inner (reduce add-pattern
                               {:tables (array-map)
                                :prefix (str "n" k "_")
                                :nonnull #{}
                                :variables outer
                                :conditions []
                                :params []}
                               (map-indexed #(assoc %2 :id %1 :kind :pattern)
                                            clauses))
                 shared (filter #(contains? outer %)
                                (mapcat #(keep (fn [[tag v]]
                                                 (when (= :var tag) v))
                                               (:terms %))
                                        clauses))]
             (require! (and (<= 1 (count clauses) 16)
                            (seq shared)
                            (not-any? #(:nullable? (outer %)) shared)
                            (not-any? #(:floating? (outer %)) shared)))
             (-> state
                 (update :conditions
                         conj
                         (str "NOT EXISTS (SELECT 1 FROM "
                              (str/join ", "
                                        (map table-sql
                                             (vals (:tables inner))))
                              " WHERE "
                              (conjunction (:conditions inner))
                              ")"))
                 (update :params into (:params inner)))))
         state
         (map-indexed vector antis))

       ;; Values a negated body returned: no row may match one. Each column
       ;; is one array parameter, however many values there are.
       state
       (reduce
         (fn [state [k {:keys [variables tuples]}]]
           (let [exprs (mapv #(get-in state [:variables %]) variables)
                 kinds (mapv #(anti-kind (first (:types %))) exprs)]
             (require! (and (seq variables)
                            (sequential? tuples)
                            (<= (count tuples) max-anti-values)
                            (every? #(and %
                                          (= :scalar (:shape %))
                                          (= 1 (count (:raw-sql %)))
                                          (not (:nullable? %))
                                          (not (:floating? %)))
                                    exprs)
                            (every? some? kinds)))
             ;; A tuple no column can hold matches no row; core still
             ;; filters every returned row, so leaving it out is exact.
             (let [kept   (filterv #(and (= (count %) (count kinds))
                                         (every? true?
                                                 (map anti-value? kinds %)))
                                   tuples)
                   alias  (str "dtlv_anti" k)
                   fields (mapv #(str alias ".c" %) (range (count kinds)))]
               (if (empty? kept)
                 state
                 (-> state
                     (update :conditions
                             conj
                             (str "NOT EXISTS (SELECT 1 FROM unnest("
                                  (str/join ", "
                                            (map #(str "?::" (:cast %) "[]")
                                                 kinds))
                                  ") AS " alias "("
                                  (str/join ", "
                                            (map #(str "c" %)
                                                 (range (count kinds))))
                                  ") WHERE "
                                  (conjunction
                                    (map (fn [field expr kind]
                                           (str field " = "
                                                (first (:raw-sql expr))
                                                (when (= :text (:kind kind))
                                                  " COLLATE \"C\"")))
                                         fields exprs kinds))
                                  ")"))
                     (update :params
                             into
                             (map (fn [i kind]
                                    (jdbc/untyped
                                      (anti-array kind
                                                  (map #(nth % i) kept))))
                                  (range)
                                  kinds)))))))
         state
         (map-indexed vector anti-values))

       ;; Key values outside which no row joins the rest of the query: keep
       ;; the rows that equal one. Rows outside them may stay, so when a
       ;; column or a value's equality with it is uncertain, the statement
       ;; stays unnarrowed. A value of another kind equals no row.
       state
       (reduce
         (fn [state [k {:keys [variables tuples]}]]
           (let [exprs (mapv #(get-in state [:variables %]) variables)
                 kinds  (mapv #(anti-kind (first (:types %))) exprs)
                 valid? (and (seq variables)
                             (sequential? tuples)
                             (<= (count tuples) max-anti-values)
                             (every? #(and %
                                           (= :scalar (:shape %))
                                           (= 1 (count (:raw-sql %)))
                                           (not (:nullable? %))
                                           (not (:floating? %)))
                                     exprs)
                             (every? some? kinds)
                             (every? #(and (= (count %) (count kinds))
                                           (every? true?
                                                   (map certain-value? kinds
                                                        %)))
                                     tuples))
                 kept   (when valid?
                          (filterv #(every? true? (map anti-value? kinds %))
                                   tuples))
                 alias  (str "dtlv_values" k)
                 fields (mapv #(str alias ".c" %) (range (count kinds)))]
             (cond
               (not valid?) state
               (empty? kept) (update state :conditions conj "FALSE")
               :else
               (-> state
                   (update :conditions
                           conj
                           (str "EXISTS (SELECT 1 FROM unnest("
                                (str/join ", "
                                          (map #(str "?::" (:cast %) "[]")
                                               kinds))
                                ") AS " alias "("
                                (str/join ", "
                                          (map #(str "c" %)
                                               (range (count kinds))))
                                ") WHERE "
                                (conjunction
                                  (map (fn [field expr kind]
                                         (str field " = "
                                              (first (:raw-sql expr))
                                              (when (= :text (:kind kind))
                                                " COLLATE \"C\"")))
                                       fields exprs kinds))
                                ")"))
                   (update :params
                           into
                           (map (fn [i kind]
                                  (jdbc/untyped
                                    (anti-array kind
                                                (map #(nth % i) kept))))
                                (range)
                                kinds))))))
         state
         (map-indexed vector values))

       variables (decimal-expressions
                   (:variables state)
                   (:datalevin.query.source/decimal-expressions request))
       transport-vars
       (if carrier
         (let [expr (variables carrier)]
           (require! (and (= :ref (:shape expr))
                          (= ref/type-name (get-in expr [:type :name]))
                          (= [:long]
                             (get-in expr [:type :parameters :key-types]))
                          (= 1 (count (:sql expr)))
                          (#{"int2" "int4" "int8"} (first (:types expr)))
                          (not (contains? (:bindings request) carrier))
                          (not-any? #(and (= carrier (:variable %))
                                          (= :aggregate (:kind %)))
                                    (:find request))))
           (assoc variables carrier (assoc expr :shape :scalar :type :long)))
         variables)

       _ (doseq [{:keys [kind variable operator]} (:find request)
                 :when (and (= :aggregate kind)
                            (:nullable? (variables variable)))]
           (require! (and (#{:min :max} operator)
                          (contains? (:datalevin.query.source/ignore-nil-extrema
                                       request)
                                     variable))))
       native-expressions (get state :native-expressions {})
       _ (require! (every? #(contains? native-expressions %)
                           (keys native-specs)))
       filters (mapv
                 (fn [p]
                   (let [membership? (and (= carrier sample-key)
                                          carrier
                                          (= :in (:operator p))
                                          (= [:var carrier] (first (:args p)))
                                          (= p (peek (:clauses request))))]
                     (condition-filter (if membership? transport-vars variables)
                                       p)))
                 predicates)
       variables transport-vars
       conditions (into (:conditions state) (map first filters))
       bound-mode (or (:bound-join-mode request)
                      (when (:dependent-order? request) :dependent))
       demand? (and (not input)
                    (not (:window request))
                    (not bound-mode))
       conditions (if demand?
                    (:conditions (presence/normalize conditions
                                                     variables
                                                     predicates
                                                     (:nonnull state)))
                    conditions)
       params (into (:params state) (mapcat second) filters)
       _ (require! (<= (count params) 65535))
       ;; Preserve declaration order beyond ten aliases: lexical r10/r2
       ;; ordering changes PostgreSQL's bounded join search and GEQO input.
       tables (sort-by :ordinal (vals (:tables state)))
       columns (mapcat (fn [{:keys [alias accepted columns]}]
                         (map #(vector (str alias "." (jdbc/identifier %))
                                       (get-in accepted
                                               [:requirements :columns %
                                                :type]))
                              columns))
                 tables)
       ;; Backend-only intermediate values do not consume the wire row cap.
       oversized "FALSE"
       collation-guards
       (map
         (fn [{:keys [collation]}]
           (require! (and (integer? collation)
                          (pos? collation)))
           (str
             (str "NOT COALESCE((SELECT collisdeterministic FROM "
                  "pg_catalog.pg_collation WHERE oid=")
             collation
             "::oid), FALSE)"))
         (vals native-expressions))

       invalid
       (str/join
         " OR "
         (concat
           collation-guards
           (cons "FALSE"
                 (keep (fn [[sql type]]
                         (case type
                           "numeric"
                           (str sql "::text IN ('NaN','Infinity','-Infinity')")
                           ("timestamptz" "date" "timestamp")
                           (str "NOT isfinite(" sql ")")
                           nil))
                       columns))))

       invalid (str "COALESCE((" invalid "),FALSE)")
       bad (str "(" oversized ") OR (" invalid ")")
       used (vec (distinct (concat (map :variable (:find request))
                                   (:with request))))
       _ (require! (every? variables used))
       fields (into {}
                    (map-indexed
                      (fn [i v] [v
                                 (mapv #(str "v" i "_" %)
                                       (range (count (:sql (variables v)))))]))
                    used)
       scale-fields (into {}
                          (keep-indexed (fn [i v]
                                          (when (= ["numeric"]
                                                   (:types (variables v)))
                                            [v (str "d" i)])))
                          used)
       distinct-select
       (concat
         (mapcat (fn [v]
                   (map
                     #(str "CASE WHEN " bad " THEN NULL ELSE " %1 " END AS " %2)
                     (or (:sql (native-expressions v)) (:sql (variables v)))
                     (fields v)))
           used)
         (map (fn [[v name]]
                (str "CASE WHEN " bad
                     " THEN NULL ELSE "
                     (or (first (:scales (variables v)))
                         (str "scale(" (first (:sql (variables v))) ")"))
                     " END AS " name))
              scale-fields)
         [(str "(" oversized ") AS oversized")
          (str "(" invalid ") AS invalid")])

       aggregate? (some #(= :aggregate (:kind %)) (:find request))
       outputs (mapv (fn [{:keys [kind variable] :as find}]
                       (if (= kind :variable)
                         (assoc (variables variable) :sql (fields variable))
                         (aggregate find
                                    (cond-> (variables variable)
                                      (contains? native-expressions variable)
                                      (assoc :native-extremum? true))
                                    (fields variable)
                                    predicates)))
                     (:find request))
       _ (require!
           (and (vector? (:columns request))
                (= (count outputs) (count (:columns request)))
                (every? true?
                        (map (fn [find output column]
                               (and (= (:type column)
                                       (if (= :variable (:kind find))
                                         (:type output)
                                         (if (#{:count :count-distinct}
                                              (:operator find))
                                           :long
                                           :data)))
                                    (= (:nullable? column)
                                       (boolean
                                         (or (#{:min :max} (:operator find))
                                             (and (= :variable (:kind find))
                                                  (:nullable? output)))))))
                             (:find request)
                             outputs
                             (:columns request)))))
       output-fields (mapv #(str "o" %)
                           (range (reduce + (map #(count (:sql %)) outputs))))
       _ (require! (<= (count output-fields) 128))
       output-expressions (mapcat :sql outputs)
       grouping (vec (distinct (mapcat (fn [{:keys [kind variable]}]
                                         (when (= :variable kind)
                                           (cond-> (fields variable)
                                             (scale-fields variable)
                                             (conj (scale-fields variable)))))
                                 (:find request))))
       bound (when bound-mode
               (bound-from tables input (:edges state) bound-mode))
       ;; Leave unrestricted graphs to PostgreSQL, including above
       ;; join_collapse_limit.
       from (or (:from bound)
                (str/join ", "
                          (cond-> (mapv table-sql tables)
                            input (conj (:sql input)))))
       ;; MIN/MAX and the validation flags are insensitive to duplicates.
       ;; Let PostgreSQL aggregate the join directly instead of building a
       ;; distinct intermediate relation. Other reducers keep Datalog's
       ;; distinct find/with witness semantics.
       extrema-only? (every? #(and (= :aggregate (:kind %))
                                   (#{:min :max} (:operator %)))
                             (:find request))
       ;; These passes preserve all visible values and validation effects.
       ;; Unsupported demands retain the ordinary join and reducer path.
       protection (when demand?
                    (summary/choose
                      {:tables tables
                       :input input
                       :grouping grouping
                       :window (:window request)
                       :find (:find request)
                       :with (:with request)
                       :optional? (seq optional-patterns)
                       :absence? (seq (concat absences antis anti-values
                                              values))
                       :used used
                       :variables variables
                       :native-expressions native-expressions
                       :conditions conditions
                       :oversized oversized
                       :params params
                       :bad bad
                       :binary-associations (::binary-associations request)}))
       matched-from (if (:applied? protection) (:from protection) from)
       matched-conditions
       (if (:applied? protection) (:conditions protection) conditions)

       ;; The execution projection masks invalid values. That CASE hides
       ;; the underlying key's ndistinct from PostgreSQL, often predicting
       ;; just a few dozen groups even for a primary key with a million
       ;; values. Estimate group count on the raw key in the same scoped
       ;; FROM/WHERE.
       ;; Every grouping variable must have a raw long or string column.
       estimate-key (when (and (::estimate? request)
                               aggregate?
                               (nil? input)
                               (nil? bound)
                               (nil? (:window request))
                               (seq grouping)
                               (every? #(or (= :variable (:kind %))
                                            (#{:count :sum} (:operator %)))
                                       (:find request)))
                      (let [keys (for [{:keys [kind variable]} (:find request)
                                       :when (= :variable kind)]
                                   (when (#{:long :string}
                                          (:type (variables variable)))
                                     (first (:sql (variables variable)))))]
                        (when (and (seq keys) (every? some? keys))
                          (str/join ", " keys))))
       ;; Delegated relations are tables with a validated primary key. When
       ;; the projection carries every joined table's key columns, each
       ;; matched row is already distinct, and DISTINCT would only hash or
       ;; sort every row before grouping. Input rows, bound-join CTEs and
       ;; protected rewrites can repeat a table row, so they keep it.
       projected (into #{}
                       (comp (remove native-expressions)
                             (mapcat #(:raw-sql (variables %))))
                       used)
       ;; A table's key is also determined when each key column equals a
       ;; determined column or a constant: at most one of its rows joins,
       ;; and then all its columns are determined.
       column      (fn [alias c] (str alias "." (jdbc/identifier c)))
       key-of      (fn [{:keys [alias accepted]}]
                     (mapv #(column alias %) (pm/key-columns accepted)))
       determined
       (loop [known (into projected (:fixed state))]
         (let [known' (reduce
                        (fn [known [a b]]
                          (into known
                                (mapcat (fn [x y]
                                          (cond (known x) [y]
                                                (known y) [x]))
                                        a b)))
                        known (:same state))
               known' (reduce
                        (fn [known {:keys [alias columns] :as table}]
                          (if (every? known (key-of table))
                            (into known (map #(column alias %)) columns)
                            known))
                        known' tables)]
           (if (= known known') known (recur known'))))
       keyed? (and (nil? input)
                   (nil? bound)
                   (not (:applied? protection))
                   (every? #(every? determined (key-of %)) tables))
       floating (into #{} (keep (fn [[v e]] (when (:floating? e) v)))
                      (:variables state))
       _ (require!
           (or (empty? floating)
               (and keyed?
                    (not aggregate?)
                    (nil? (:window request))
                    (not-any? (fn [clause]
                                (and (not= :pattern (:kind clause))
                                     (some floating
                                           (tree-seq coll? seq clause))))
                              (:clauses request)))))
       matched (str "SELECT "
                    (when-not (or extrema-only? keyed?) "DISTINCT ")
                    (str/join ", " distinct-select)
                    " FROM " matched-from
                    " WHERE " (conjunction matched-conditions))
       result (str "SELECT "
                   (str/join
                     ", "
                     (map #(str %1 " AS " %2) output-expressions output-fields))
                   ", "
                   (if aggregate? "bool_or(oversized)" "oversized")
                   " AS oversized, "
                   (if aggregate? "bool_or(invalid)" "invalid")
                   " AS invalid FROM matched"
                   (when (and aggregate?
                              (seq grouping))
                     (str " GROUP BY " (str/join ", " grouping)))
                   (when aggregate? " HAVING count(*) > 0"))
       size (str/join " + "
                      (map
                        #(str "COALESCE(octet_length(" % "::text)::bigint,0)")
                        output-fields))
       too-large (str "oversized OR (" size ") > " (long max-row-bytes))
       ;; Size each row once. OFFSET 0 keeps PostgreSQL from inlining the
       ;; flag into every column's CASE; the subquery still streams.
       safe "NOT dtlv_too_large AND NOT invalid"
       window
       (when (:window request)
         (window-sql (:window request) outputs output-fields max-row-bytes))]
      (or
        (when (:datalevin.query.source/existence-key request)
          (keyed-existence request
                           tables
                           variables
                           conditions
                           invalid
                           columns
                           max-row-bytes))
        (cond->
          {:sql
           (str "WITH " (when-let [cte (:cte bound)] (str cte ", "))
                "matched AS (" matched
                "), result AS (" result
                ")"
                (if window
                  (:sql window)
                  (str " SELECT dtlv_too_large, invalid, "
                       (str/join ", "
                                 (map #(str "CASE WHEN " safe " THEN " % " END")
                                      output-fields))
                       " FROM (SELECT *, "
                       too-large
                       " AS dtlv_too_large FROM result OFFSET 0) AS checked")))

           :params (into (or (:params protection) params) (:params window))
           :layout (mapv #(dissoc % :sql :modifier) outputs)
           :columns (:columns request)
           :physical-columns (count output-fields)
           :max-rows (when (and aggregate?
                                (empty? grouping)
                                (nil? window))
                       1)}
          (and (= :sample (::estimate? request))
               sample-key
               (= :in (:operator (peek predicates)))
               (= [:var sample-key] (first (:args (peek predicates))))
               (nil? input)
               (nil? bound)
               (<= 1 (count (second (second (:args (peek predicates))))) 256))
          (assoc :fanout-query
                 (fanout-query (first (:sql (variables sample-key)))
                               tables
                               state
                               from
                               conditions
                               params
                               predicates
                               filters
                               variables))
          estimate-key (assoc :size-query
                              {:sql (str "SELECT " estimate-key
                                         ", sum(1::numeric) FROM " from
                                         " WHERE " (conjunction conditions)
                                         " GROUP BY " estimate-key)
                               :params params})
          (:cte bound) (assoc :protected-prefix? true))))
    (catch clojure.lang.ExceptionInfo e
      (if (::unsupported (ex-data e)) nil (throw e)))))

(defn- keyed-existence
  "Return one integer key per qualifying outer key. A second EXISTS preserves
  conversion errors from other qualifying witnesses when their type needs it."
  [request tables variables conditions invalid columns max-row-bytes]
  (let [v     (:datalevin.query.source/existence-key request)
        pred  (peek (:clauses request))
        xs    (second (second (:args pred)))
        field (first (:sql (variables v)))]
    (when (and v
               (= [{:kind :variable :variable v}] (:find request))
               (= 1 (count tables))
               (empty? (:with request))
               (nil? (:inputs request))
               (nil? (:window request))
               (= :in (:operator pred))
               (= [:var v] (first (:args pred)))
               (vector? xs)
               (seq xs)
               (= :long (:type (variables v)))
               (every? int? xs)
               (= (last conditions) (first (predicate-filter variables pred)))
               ;; Compiler-owned conditions before the final membership
               ;; test are reused twice. Restrict this lowering to
               ;; parameter-free predicates.
               (not-any? #(str/includes? % "?") (butlast conditions)))
      (let [qual  (conjunction (conj (vec (butlast conditions))
                                     (str field " = k.v")))
            probe (str "SELECT 1 FROM " (table-sql (first tables))
                       " WHERE " qual)
            guard (if (some (fn [[_ t]]
                              (#{"numeric" "timestamptz" "date" "timestamp"} t))
                            columns)
                    (str "EXISTS (" probe " AND (" invalid "))")
                    "FALSE")
            size  (str "octet_length(k.v::text) > " (long max-row-bytes))]
        {:sql (str "SELECT "
                   size
                   ", "
                   guard
                   ", CASE WHEN NOT ("
                   size
                   ") THEN k.v END "
                   "FROM (SELECT DISTINCT v FROM (VALUES "
                   (str/join "," (repeat (count xs) "(?::int8)"))
                   ") AS bindings(v)) AS k WHERE EXISTS ("
                   probe
                   ")")
         :params xs
         :columns (:columns request)
         :physical-columns 1
         :layout [{:shape :scalar :type :long :types ["int8"]}]}))))

(defn compile-fragment
  [views request max-row-bytes]
  (when (= :relational-fragment (:mode request))
    (compile-query views (assoc request :mode :relational) max-row-bytes)))

(defn fragment-binding-rows
  "Key rows that fit one statement of a fragment compiled with one key row:
  every row adds its own parameters within the protocol's 65535."
  [compiled request]
  (let [per-row (count (:params (input-relation
                                  (assoc request :mode :relational))))
        fixed   (- (count (:params compiled)) per-row)]
    (max 1 (min max-input-bindings (quot (- 65535 fixed) (max 1 per-row))))))

(defn compile-window
  [views request max-row-bytes]
  (when (and (= :relational-window (:mode request))
             (:window request)
             (not (:inputs request)))
    (compile-query views (assoc request :mode :relational) max-row-bytes)))

(defn row-reader
  "Prepare cursor-local decoders. Constructors are runtime state and never
  enter the portable SQL plan or its captured metadata. Each column's reader
  resolves its types and result positions once, not per row."
  [query]
  (let [^objects readers
        (loop [index  3
               out    []
               layout (:layout query)]
          (if-let [{:keys [shape types count?] :as column} (first layout)]
            (let [fs     (mapv plan/value-reader
                               types
                               (range index (+ index (count types))))
                  values (fn [rs] (mapv #(% rs) fs))
                  read   (case shape
                           :ref (let [c (ref/reference-constructor (:type
                                                                     column))]
                                  (fn [rs] (c (values rs))))
                           :tuple values
                           :scalar (first fs))
                  ;; clojure.core/count returns a boxed Integer for
                  ;; ordinary collections. Preserve that representation in
                  ;; return maps.
                  read   (if count?
                           (fn [rs]
                             (let [x (read rs)]
                               (if (<= (long x) Integer/MAX_VALUE) (int x) x)))
                           read)]
              (recur (+ index (count types)) (conj out read) (next layout)))
            (object-array out)))

        n (alength readers)]
    (fn [^ResultSet rs]
      (when (.getBoolean rs 1) (jdbc/fail! :query-source/limit :decode))
      (when (.getBoolean rs 2) (jdbc/fail! :query-source/invalid :decode))
      (loop [i   0
             out (transient [])]
        (if (< i n)
          (recur (inc i) (conj! out ((aget readers i) rs)))
          (persistent! out))))))

(defn read-row [query rs] ((row-reader query) rs))
