(ns ^:no-doc datalevin.federation.sql.relational
  "Exact SQL delegation of flat joins and aggregates over the tables of one
  database file. Shapes whose Datalevin semantics are not established in SQL
  are declined, and core executes them as fact accesses."
  (:require
   [clojure.string :as str]
   [datalevin.federation.entity-ref :as ref]
   [datalevin.federation.sql.jdbc :as jdbc]
   [datalevin.query.source.value :as value])
  (:import
   [java.math BigDecimal]
   [java.sql ResultSet]))

(set! *warn-on-reflection* true)

(defn- unsupported!
  []
  (throw (ex-info "Relational shape requires core execution"
                  {::unsupported true})))
(defn- require! [ok] (when-not ok (unsupported!)))
(defn- conjunction
  [xs]
  (if (seq xs) (str/join " AND " (map #(str "(" % ")") xs)) "TRUE"))

(defn like-pattern
  "A pattern for SQL LIKE ... ESCAPE '!' matching what the native matcher
  matches: `%`, `_` and `!` escapes carry over, and a trailing unescaped `!`
  is dropped as the native matcher ignores it. Invalid escapes return nil."
  [pattern]
  (when (string? pattern)
    (let [^String pattern pattern
          n (.length pattern)]
      (loop [i 0]
        (if (= i n)
          pattern
          (let [c (.charAt pattern i)]
            (cond (= c \u0000) nil
                  (= c \!) (if (= (inc i) n)
                             (.substring pattern 0 i)
                             (when (#{\! \% \_} (.charAt pattern (inc i)))
                               (recur (+ i 2))))
                  :else (recur (inc i)))))))))

(defn- scale
  [sql-type]
  (when-let [[_ s] (re-matches #"DECIMAL\([0-9]+,\s*([0-9]+)\)" (str sql-type))]
    (Long/parseLong s)))

(defn- precision
  [sql-type]
  (when-let [[_ p] (re-matches #"DECIMAL\(([0-9]+),\s*[0-9]+\)" (str sql-type))]
    (Long/parseLong p)))

;; An expression is a variable's SQL: one field per key column for an entity
;; (:shape :ref), or one field for a scalar column (:shape :scalar).

(defn- column-sql
  [{:keys [text]} alias column type]
  (let [sql (str alias "." (jdbc/identifier column))]
    ;; Strings compare, group and match LIKE by binary code points.
    (if (= :string type) (text sql) sql)))

(defn- key-expression
  [engine {:keys [accepted alias]}]
  (let [{:keys [primary-key columns]} (:requirements accepted)
        types (mapv #((:logical-type engine) (:sql-type (get columns %)))
                    primary-key)]
    {:shape :ref
     :type (get-in accepted [:identity :type])
     :types types
     :sql (mapv #(column-sql engine alias %1 %2) primary-key types)
     :scales (mapv #(scale (:sql-type (get columns %))) primary-key)}))

(defn- value-expression
  [engine {:keys [accepted alias]} attribute]
  (let [{:keys [primary-key columns]} (:requirements accepted)]
    (if (= attribute (get-in accepted [:identity :attribute]))
      (do (require! (= 1 (count primary-key)))
          (let [column (first primary-key)
                type   ((:logical-type engine)
                         (:sql-type (get columns column)))]
            {:shape :scalar
             :type type
             :types [type]
             :sql [(column-sql engine alias column type)]
             :scales [(scale (:sql-type (get columns column)))]
             :precisions [(precision (:sql-type (get columns column)))]
             :columns []}))
      (let [body   (get-in accepted [:attributes attribute])
            column (get-in body [:extraction :expression 1])
            type   (:type body)]
        (require! (and body
                       column
                       type))
        {:shape :scalar
         :type type
         :types [type]
         :sql [(column-sql engine alias column type)]
         :scales [(scale (:sql-type (get columns column)))]
         :precisions [(precision (:sql-type (get columns column)))]
         :columns [column]}))))

(defn- string-fields
  [{:keys [sql types]}]
  (keep (fn [[field t]] (when (= :string t) field)) (map vector sql types)))

(def ^:private equality-types #{:long :string :boolean :uuid :bigdec})

(defn- same-domain?
  [a b]
  (and (= (:shape a) (:shape b))
       (= (:type a) (:type b))
       (= (:types a) (:types b))
       (= (:scales a) (:scales b))
       (every? equality-types (:types a))))

(defn- equal-sql
  "Query-key equality of two expressions of one domain. Floating values are
  declined: query keys separate -0.0 from 0.0 and equate NaN with itself."
  [a b]
  (require! (same-domain? a b))
  (conjunction (map #(str %1 " = " %2) (:sql a) (:sql b))))

(defn- equiv-equal-sql
  "Predicate equality of two expressions. Query-key equality (equal-sql)
  stays strict for joins; predicate equivalence compares numeric value,
  so decimals of different scales delegate here. Cross-category numeric
  pairs decline: SQL would compare them numerically where equivalence
  does not."
  [a b]
  (if (same-domain? a b)
    (equal-sql a b)
    (do (require! (and (= :scalar (:shape a))
                       (= :scalar (:shape b))
                       (= [:bigdec] (:types a))
                       (= [:bigdec] (:types b))
                       ;; DuckDB compares decimals at their common
                       ;; precision, capped at 38 digits; wider casts
                       ;; overflow at runtime.
                       (let [pa (first (:precisions a))
                             pb (first (:precisions b))
                             sa (first (:scales a))
                             sb (first (:scales b))]
                         (and pa pb sa sb
                              (<= (+ (max (- pa sa) (- pb sb))
                                     (max sa sb))
                                  38)))))
        (str (first (:sql a)) " = " (first (:sql b))))))

(defn- integral-param
  "Bindable long for an integral constant, or nil when the constant is
  not integral or is out of long range."
  [x]
  (cond (int? x) (long x)
        (instance? clojure.lang.BigInt x)
        (try (.longValueExact (.toBigInteger ^clojure.lang.BigInt x))
             (catch ArithmeticException _ nil))
        (instance? java.math.BigInteger x)
        (try (.longValueExact ^java.math.BigInteger x)
             (catch ArithmeticException _ nil))))

(defn- decimal-param
  "Literal x rescaled exactly to a column's scale, or declined when the
  rescale is inexact or the result needs more than DuckDB's 38 decimal
  digits. Rescaling preserves every comparison, ordered or equal. The
  projected precision (existing precision plus the scale shift) is
  checked before expanding: rescaling a compact 1E+100000 would
  otherwise allocate the full expanded unscaled value first. A nonzero
  value projecting below one digit, such as 1E-100000 at scale 2, has
  digits past the new scale and can never rescale exactly."
  [x s]
  (let [y (if (some? s)
            (do (require! (or (zero? (.signum ^BigDecimal x))
                              (<= 1
                                  (+ (.precision ^BigDecimal x)
                                     (long s)
                                     (- (.scale ^BigDecimal x)))
                                  38)))
                (try (.setScale ^BigDecimal x (int s)
                                java.math.RoundingMode/UNNECESSARY)
                     (catch ArithmeticException _ (unsupported!))))
            x)]
    (require! (<= (.precision ^BigDecimal y) 38))
    y))

(defn- literal-sql
  "Equality of an expression with a known value. Floating values are
  declined: Datalevin tells -0.0 from 0.0 where SQL equality does not.
  :strict is query-key equality for bound variables: a decimal at a
  different scale never matches. :equiv is predicate and pattern-constant
  equivalence, which follows Clojure numeric equality across scale and
  integral representation. Unconvertible values decline the plan."
  [mode {:keys [shape type types sql scales precisions]} x]
  (let [xs (case shape
             :ref (do (require! (and (ref/entity-ref? x)
                                     (value/matches-type? type x)))
                      (ref/key-tuple x))
             :scalar [x])]
    (require! (= (count xs) (count sql)))
    (let [parts (map (fn [field t s p x]
                       (cond
                         ;; A column holds values of its own scale only,
                         ;; so under query-key equality only a scale
                         ;; match can succeed. Equivalence compares
                         ;; numeric value regardless of scale, but the
                         ;; literal binds at the column scale so DuckDB
                         ;; never sees a wider decimal than the column.
                         (= :bigdec t)
                         (if (instance? BigDecimal x)
                           (cond (and (= :strict mode)
                                      (not= s (.scale ^BigDecimal x)))
                                 ["FALSE" []]
                                 (and (= :strict mode) p
                                      (< p (.precision ^BigDecimal x)))
                                 ["FALSE" []]
                                 (= :strict mode)
                                 [(str field " = ?") [x]]
                                 :else
                                 [(str field " = ?")
                                  [(decimal-param x s)]])
                           (unsupported!))
                         (= :long t)
                         (if (= :strict mode)
                           (do (require! (int? x))
                               [(str field " = ?") [(long x)]])
                           (let [v (integral-param x)]
                             (require! (some? v))
                             [(str field " = ?") [v]]))
                         (#{:string :boolean :uuid} t)
                         (do (require! (value/matches-type? t x))
                             [(str field " = ?") [x]])
                         :else (unsupported!)))
                     sql
                     types
                     scales
                     (or precisions (repeat nil))
                     xs)]
      [(conjunction (map first parts)) (vec (mapcat second parts))])))

(def ^:private comparisons {:< "<" :<= "<=" :> ">" :>= ">="})
(def ^:private reversed {:< :> :<= :>= :> :< :>= :<= := := :not= :not=})

(defn- ordered-sql
  "`expr op x` as Datalevin's compare decides it. Clojure's compare treats
  NaN as equal to every number, so NaN satisfies <= and >= but not < or >."
  [{:keys [shape types sql scales]} op x {:keys [nan]}]
  (require! (and (= :scalar shape)
                 (comparisons op)))
  (let [t     (first types)
        field (first sql)
        cmp   (str field " " (comparisons op) " ?")]
    (cond (and (= :long t)
               (int? x))
          [cmp [(long x)]]
          (and (= :bigdec t)
               (or (int? x) (decimal? x)))
          [cmp [(decimal-param (bigdec x) (first scales))]]
          (and (#{:double :float} t)
               (or (int? x)
                   (and (double? x)
                        (not (Double/isNaN x)))))
          [(if (#{:<= :>=} op)
             (str cmp " OR " (nan field))
             (str cmp " AND NOT " (nan field))) [(double x)]]
          ;; With an ASCII bound, the first differing character orders
          ;; UTF-16 code units and UTF-8 bytes alike; non-ASCII sorts after
          ;; ASCII in both.
          (and (= :string t)
               (string? x)
               (every? #(< 0 (int %) 128) x))
          [cmp [x]]
          :else (unsupported!))))

(defn- predicate-sql
  [variables nonnegative {:keys [kind operator args semantics-version]} engine]
  (require! (and (= :predicate kind)
                 (= 1 semantics-version)
                 (= 2 (count args))))
  (let [[a b]    args
        swap?    (and (= :const (first a))
                      (= :var (first b)))
        [a b op] (if swap? [b a (reversed operator)] [a b operator])
        expr     (when (= :var (first a)) (variables (second a)))]
    (require! (and op
                   expr))
    (if (= :var (first b))
      (let [other (variables (second b))]
        (require! other)
        (case op
          := [(equiv-equal-sql expr other) []]
          :not= [(str "NOT (" (equiv-equal-sql expr other) ")") []]
          (do (require! (and (comparisons op)
                             (= [:long] (:types expr))
                             (= [:long] (:types other))))
              [(str (first (:sql expr))
                    " " (comparisons op)
                    " " (first (:sql other))) []])))
      (let [x (second b)]
        (require! (= :const (first b)))
        (case op
          (:= :not=) (let [[sql params] (literal-sql :equiv expr x)]
                       [(if (= op :not=) (str "NOT (" sql ")") sql) params])
          (:< :<= :> :>=) (do (when (and (#{:> :>=} op)
                                         (int? x)
                                         (not (neg? (long x))))
                                (vswap! nonnegative conj (second a)))
                              (ordered-sql expr op x engine))
          (:in :not-in)
          (let [t (first (:types expr))]
            (require! (and (= :scalar (:shape expr))
                           (#{:long :string} t)
                           (or (sequential? x) (set? x))
                           (<= (count x) 1024)))
            (let [convert (fn [v]
                            (cond (nil? v) nil
                                  (= :long t) (let [p (integral-param v)]
                                               (require! (some? p))
                                               p)
                                  :else (do (require! (string? v)) v)))
                  xs      (vec (distinct (keep convert x)))]
              [(if (empty? xs)
                 (if (= op :in) "FALSE" "TRUE")
                 (str (first (:sql expr))
                      (if (= op :in) " IN (" " NOT IN (")
                      (str/join ", " (repeat (count xs) "?"))
                      ")")) xs]))
          (:like :not-like) (let [p (like-pattern x)]
                              (require! (and (= [:string] (:types expr))
                                             p))
                              [(str (when (= op :not-like) "NOT ")
                                    (first (:sql expr))
                                    " LIKE ? ESCAPE '!'") [p]])
          (unsupported!))))))

(defn- aggregate-sql
  [{:keys [operator variable]} expr field nonnegative]
  (let [t (first (:types expr))]
    (case operator
      :count {:sql "count(*)" :type :long :count? true}
      :count-distinct (do (require! (and (= 1 (count field))
                                         (every? equality-types (:types expr))))
                          {:sql (str "count(DISTINCT " (first field) ")")
                           :type :long
                           :count? true})
      :sum (do (require! (and (= :scalar (:shape expr))
                              (or (and (= :bigdec t)
                                       (some-> (first (:precisions expr))
                                               (<= 18)))
                                  (and (= :long t)
                                       (contains? nonnegative variable)))))
               ;; Nonnegative partial sums cannot overflow before the total
               ;; does. A decimal sum widens to 38 digits and raises an
               ;; error past them, where the native sum is exact. Inputs of
               ;; at most 18 digits need over 10^20 rows to reach that.
               {:sql (if (= :long t)
                       (str "CAST(sum(" (first field) ") AS BIGINT)")
                       (str "sum(" (first field) ")"))
                :type t})
      (:min :max) (do (require! (and (= :scalar (:shape expr))
                                     (#{:long :bigdec} t)))
                      {:sql (str (name operator) "(" (first field) ")")
                       :type t})
      (unsupported!))))

(defn- sources!
  [engine descriptor request]
  (let [sources (:sources request)]
    (require! (and (vector? sources)
                   (seq sources)))
    (into
      {}
      (map (fn [{:keys [symbol] d :descriptor}]
             (require!
               (and (= (:provider engine)
                       (get-in d
                               [:datalevin.federation.sql/accepted :dependencies
                                :provider :name]))
                    (= (:source-instance-id d) (:source-instance-id descriptor))
                    (= (:compute-context-id d) (:compute-context-id descriptor))
                    (= (:datalevin.federation.sql/profile d)
                       (:datalevin.federation.sql/profile descriptor))))
             [symbol d]))
      sources)))

(def ^:private declined-keys
  [:inputs :datalevin.query.source/decimal-expressions
   :datalevin.query.source/native-extrema
   :datalevin.query.source/existence-key
   :datalevin.query.source/integer-reference-key
   :datalevin.query.source/fanout-key])

(defn compile-query
  "An exact plan for a flat relational request over this source's database,
  or nil. The plan names each table by its definition fingerprint."
  [engine descriptor request max-row-bytes]
  (try
    (require! (and (:relational engine)
                   (= :relational (:mode request))
                   (= 1 (:semantics-version request))
                   (seq (:find request))
                   (not-any? #(seq (get request %)) declined-keys)))
    (let [hooks (merge engine (:relational engine))
          descriptors (sources! engine descriptor request)
          clauses (:clauses request)
          patterns (filterv #(= :pattern (:kind %)) clauses)
          predicates (filterv #(= :predicate (:kind %)) clauses)
          _ (require! (and (= (count clauses)
                              (+ (count patterns) (count predicates)))
                           (<= 1 (count patterns) 32)))
          ;; One table instance per source and entity: a key selects one
          ;; row.
          state
          (reduce
            (fn [{:keys [tables] :as state} {:keys [id source-symbol terms]}]
              (require! (= 3 (count terms)))
              (let [[entity [atag attribute] val] terms
                    d        (descriptors source-symbol)
                    _        (require! (and d
                                            (= :const atag)))
                    accepted (:datalevin.federation.sql/accepted d)
                    k        [source-symbol
                              (if (= :ignore (first entity))
                                [:occurrence id]
                                entity)]
                    table    (or (tables k)
                                 {:alias (str "r" (count tables))
                                  :accepted accepted
                                  :fingerprint (:definition-fingerprint d)})
                    ;; Fact access reads the key only for a named entity
                    ;; or an identity attribute, but always reads the value.
                    kexpr    (when-not (= :ignore (first entity))
                               (key-expression hooks table))
                    vexpr    (value-expression hooks table attribute)
                    state    (-> state
                                 (assoc-in [:tables k] table)
                                 (update :strings into (string-fields kexpr))
                                 (update :strings into (string-fields vexpr))
                                 (update :conditions
                                         into
                                         (map #(str (:alias table)
                                                    "."
                                                    (jdbc/identifier %)
                                                    " IS NOT NULL")
                                              (:columns vexpr))))]
                (reduce
                  (fn [state [term expr]]
                    (case (first term)
                      :ignore state
                      :const (let [[sql params] (literal-sql :equiv expr
                                                             (second term))]
                               (-> state
                                   (update :conditions conj sql)
                                   (update :params into params)))
                      :var (let [v      (second term)
                                 before (get-in state [:variables v])
                                 state  (if before
                                          (update state
                                                  :conditions
                                                  conj
                                                  (equal-sql before expr))
                                          (assoc-in state [:variables v] expr))]
                             (if (contains? (:bindings request) v)
                               (let [[sql params] (literal-sql
                                                    :strict expr
                                                    (get-in request
                                                            [:bindings v]))]
                                 (-> state
                                     (update :conditions conj sql)
                                     (update :params into params)))
                               state))
                      (unsupported!)))
                  state
                  [[entity kexpr]
                   [val (dissoc vexpr :columns)]])))
            {:tables (array-map) :variables {} :conditions [] :params []
             :strings (sorted-set)}
            patterns)

          variables (:variables state)
          nonnegative (volatile! #{})
          filters (mapv #(predicate-sql variables nonnegative % hooks)
                        predicates)
          used (vec (distinct (concat (map :variable (:find request))
                                      (:with request))))
          ;; SQL DISTINCT merges NaNs and signed zeros, which query keys
          ;; keep apart, so returned and grouped values must not be
          ;; floating.
          _ (require! (every? #(some->> (variables %)
                                        :types
                                        (every? equality-types))
                              used))
          fields (into {}
                       (map-indexed (fn [i v] [v
                                               (mapv #(str "v" i "_" %)
                                                     (range (count (:sql
                                                                     (variables
                                                                       v)))))]))
                       used)
          aggregate? (some #(= :aggregate (:kind %)) (:find request))
          outputs (mapv (fn [{:keys [kind variable] :as find}]
                          (let [expr (variables variable)
                                n    (count (:sql expr))]
                            (if (= :variable kind)
                              {:layout {:shape (:shape expr)
                                        :type (:type expr)
                                        :types (:types expr)}
                               :sql (subvec (fields variable) 0 n)}
                              (let [{:keys [sql type count?]}
                                    (aggregate-sql find
                                                   expr
                                                   (fields variable)
                                                   @nonnegative)]
                                {:layout {:shape :scalar
                                          :type (if count? :long :data)
                                          :types [type]
                                          :count? count?}
                                 :sql [sql]}))))
                        (:find request))
          columns (:columns request)
          _ (require! (and (vector? columns)
                           (= (count outputs) (count columns))
                           (every? true?
                                   (map
                                     (fn [find output column]
                                       (and (= (:type column)
                                               (get-in output [:layout :type]))
                                            (= (:nullable? column)
                                               (boolean (#{:min :max}
                                                         (:operator find))))))
                                     (:find request)
                                     outputs
                                     columns))))
          grouping (vec (mapcat (fn [{:keys [kind variable]}]
                                  (when (= :variable kind) (fields variable)))
                          (:find request)))
          tables (vals (:tables state))
          ;; A hidden input can differ between rows with the same find and
          ;; with values. Fold the flag over each witness, then over each
          ;; group, so it never changes which rows are distinct.
          oversized
          (when-let [strings (seq (:strings state))]
            (str/join " OR "
                      (map #(str ((:bytes hooks) %) " > " (long max-row-bytes))
                           strings)))
          matched
          (str "SELECT " (when-not oversized "DISTINCT ")
               (str/join ", "
                         (mapcat (fn [v]
                                   (map #(str %1 " AS " %2)
                                        (:sql (variables v))
                                        (fields v)))
                                 used))
               (when oversized (str ", bool_or(" oversized ") AS oversized"))
               " FROM " (str/join ", "
                                  (map #(str (jdbc/relation
                                               (get-in %
                                                       [:accepted :requirements
                                                        :table]))
                                             " AS "
                                             (:alias %))
                                       tables))
               " WHERE " (conjunction (into (:conditions state)
                                            (map first filters)))
               (when oversized " GROUP BY ALL"))

          result (str "SELECT "
                      (cond (nil? oversized) "FALSE"
                            aggregate?       "bool_or(oversized)"
                            :else            "oversized")
                      ", " (str/join ", " (mapcat :sql outputs))
                      " FROM matched"
                      (when (and aggregate?
                                 (seq grouping))
                        (str " GROUP BY " (str/join ", " grouping)))
                      (when aggregate? " HAVING count(*) > 0"))
          params (into (:params state) (mapcat second) filters)]
      (require! (<= (count params) 32767))
      {:sql (str "WITH matched AS (" matched ") " result)
       :params params
       :fingerprints (into (sorted-set) (map :fingerprint) tables)
       :layout (mapv :layout outputs)})
    (catch clojure.lang.ExceptionInfo e
      (if (::unsupported (ex-data e)) nil (throw e)))))

(defn row-reader
  "Cursor-local decoding of a plan's rows. Reference constructors are
  runtime state and never enter the plan."
  [engine plan]
  (let [scalar (:scalar engine)
        layout (mapv #(cond-> %
                        (= :ref (:shape %)) (assoc ::make-ref
                                                   (ref/reference-constructor
                                                     (:type %)
                                                     ref/codec-limits)))
                     (:layout plan))]
    (fn [^ResultSet rs]
      (when (.getBoolean rs 1) (jdbc/fail! :query-source/limit :fetch))
      (loop [i   2
             out (transient [])
             [{:keys [shape types count?] :as column} & more] layout]
        (if-not column
          (persistent! out)
          (let [n      (count types)
                values (mapv #(scalar rs (+ i %1) %2 nil) (range n) types)
                x      (case shape
                         :ref ((::make-ref column) values)
                         :scalar (first values))
                ;; clojure.core/count returns an Integer when it fits.
                x      (if (and count?
                                (<= (long x) Integer/MAX_VALUE))
                         (int x)
                         x)]
            (recur (+ i n) (conj! out x) more)))))))
