(ns datalevin.federation.bench.common
  "Shared harness of the federation benchmarks: canonical answers, oracle
  comparison, timing, plan capture, bulk checksums and rule expansion."
  (:require
   [clojure.string :as str]
   [clojure.walk :as walk]
   [datalevin.core :as d])
  (:import
   [java.lang.management ManagementFactory]
   [java.nio ByteBuffer]
   [java.nio.charset StandardCharsets]
   [java.security MessageDigest]
   [java.sql DriverManager PreparedStatement ResultSet SQLException]
   [java.time LocalDateTime]))

;; Canonical answers (sets of string tuples)

(defn canonical
  "Canonical string of one answer value: decimals keep their scale, times
  are ISO-8601, an absent value is the empty-set sign."
  [v]
  (cond
    (nil? v)                    "∅"
    (instance? BigDecimal v)    (.toPlainString ^BigDecimal v)
    (instance? java.sql.Timestamp v)
    (str (.toLocalDateTime ^java.sql.Timestamp v))
    (keyword? v)                (subs (str v) 1)
    :else                       (str v)))

(defn answer
  "A result (a collection of tuples) as a set of string tuples."
  [rows]
  (into #{} (map #(mapv canonical %)) rows))

(defn compare-answers
  [expected actual]
  (let [e (answer expected)
        a (answer actual)]
    (if (= e a)
      {:status :ok :rows (count a)}
      (let [missing (remove a e)
            extra   (remove e a)]
        {:status :mismatch
         :expected-rows (count e)
         :rows (count a)
         :missing-count (count missing)
         :extra-count (count extra)
         :missing (vec (take 10 (sort missing)))
         :extra (vec (take 10 (sort extra)))}))))

(defn- hash64
  ^long [^String s]
  (let [md (MessageDigest/getInstance "SHA-256")]
    (.getLong (ByteBuffer/wrap
                (.digest md (.getBytes s StandardCharsets/UTF_8))))))

(defn row-checksum
  "Order-independent checksum: the sum, modulo 2^64, of a 64-bit hash of
  each row's canonical string form. Returns [row-count hex]."
  [rows]
  (let [[n sum] (reduce (fn [[n sum] row]
                          [(inc n)
                           (unchecked-add (long sum)
                                          (hash64 (str/join "\u001f"
                                                            (map canonical
                                                                 row))))])
                        [0 0]
                        rows)]
    [n (format "%016x" sum)]))

;; The oracle

(defn- bind!
  [^PreparedStatement stmt params]
  (doseq [[i v] (map-indexed vector params)]
    (.setObject stmt (int (inc i)) v)))

(defn- read-value
  [^ResultSet rs i]
  (let [v (.getObject rs (int i))]
    (cond
      (instance? java.sql.Timestamp v)
      (.toLocalDateTime ^java.sql.Timestamp v)
      (instance? java.sql.Date v) (.toLocalDate ^java.sql.Date v)
      :else v)))

(defn named-sql
  "Replace :name parameters in `sql` by ? and return [sql param-names].
  Casts (::type) are left alone."
  [sql]
  (let [names (atom [])
        text  (str/replace sql
                           #"(?<!:):([a-z][a-z0-9-]*)"
                           (fn [[_ n]] (swap! names conj (keyword n)) "?"))]
    [text @names]))

(defn sql-rows
  "Rows of a reference query, with :name parameters taken from `params`."
  [url sql params]
  (let [[text names] (named-sql sql)]
    (with-open [conn (DriverManager/getConnection url)
                stmt (.prepareStatement conn text)]
      (bind! stmt (map (fn [n]
                         (if (contains? params n)
                           (params n)
                           (throw (ex-info "Missing SQL parameter"
                                           {:parameter n}))))
                       names))
      (with-open [rs (.executeQuery stmt)]
        (let [n (.getColumnCount (.getMetaData rs))]
          (loop [rows (transient [])]
            (if (.next rs)
              (recur (conj! rows (mapv #(read-value rs %) (range 1 (inc n)))))
              (persistent! rows))))))))

;; Measurement

(defn attempt
  "Run f, returning {:status :ok :elapsed-ns n :result r} or a failure."
  [f]
  (let [start (System/nanoTime)]
    (try (let [result (f)]
           {:status :ok :elapsed-ns (- (System/nanoTime) start)
            :result result})
         (catch Throwable e
           {:status :failed
            :elapsed-ns (- (System/nanoTime) start)
            :failure (merge {:class (.getName (class e))
                             :message (let [m (str (ex-message e))]
                                        (subs m 0 (min 400 (count m))))}
                            (when (instance? SQLException e)
                              {:sql-state (.getSQLState ^SQLException e)})
                            (select-keys (ex-data e)
                                         [:error :reason :phase :category
                                          :maximum :attempted :limit]))}))))

(defn- median [xs] (let [v (vec (sort xs))] (v (quot (count v) 2))))

(defn summary
  "Cold and warm timings of a list of attempts, in milliseconds."
  [[cold & warm]]
  (let [ms #(/ (:elapsed-ns %) 1e6)]
    (cond-> {:cold-ms (ms cold)}
      (seq warm) (assoc :warm-median-ms (median (map ms warm))
                        :warm-min-ms (apply min (map ms warm))
                        :warm-max-ms (apply max (map ms warm))))))

(defn executed-plan
  "Run d/explain {:run? true} and total the cursor metrics per source."
  [query args]
  (attempt
    #(let [plan   (apply d/explain {:run? true} query args)
           groups (group-by :source-symbol (:cursors plan))]
       {:sources
        (into (sorted-map)
              (map (fn [[source cursors]]
                     [(str source)
                      {:cursors (count cursors)
                       :metrics (reduce (partial merge-with
                                                 (fn [a b]
                                                   (if (and (number? a)
                                                            (number? b))
                                                     (+' a b)
                                                     b)))
                                        {}
                                        (map :metrics cursors))}]))
              groups)
        :plan (pr-str (dissoc plan :cursors))})))

(defn environment
  "Host, JVM and heap of this run."
  []
  (let [os  (ManagementFactory/getOperatingSystemMXBean)
        rt  (Runtime/getRuntime)
        mem (try (.getTotalMemorySize
                   ^com.sun.management.OperatingSystemMXBean os)
                 (catch Throwable _ nil))]
    {:os (str (System/getProperty "os.name") " "
              (System/getProperty "os.version"))
     :arch (System/getProperty "os.arch")
     :cpus (.availableProcessors rt)
     :memory-bytes mem
     :jvm (str (System/getProperty "java.vm.name") " "
               (System/getProperty "java.version"))
     :max-heap-bytes (.maxMemory rt)
     :started (str (LocalDateTime/now))}))

(defn postgres-settings
  [url]
  (into (sorted-map)
        (map (fn [[k v]] [(keyword k) v]))
        (sql-rows url
                  (str "SELECT name, setting FROM pg_settings WHERE name IN"
                       " ('shared_buffers', 'work_mem', 'server_version',"
                       " 'max_parallel_workers_per_gather',"
                       " 'effective_cache_size')")
                  {})))

;; Rule expansion (the "expanded" form)

(defn- rule-call?
  [rules clause]
  (and (seq? clause) (contains? rules (first clause))))

(defn- fresh-vars
  "Rename every variable of `body` that is not a head variable."
  [body head-vars suffix]
  (walk/postwalk
    (fn [x]
      (if (and (symbol? x)
               (str/starts-with? (name x) "?")
               (not (contains? head-vars x)))
        (symbol (str (name x) "__" suffix))
        x))
    body))

(defn- substitute
  [form bindings]
  (walk/postwalk #(if (contains? bindings %) (bindings %) %) form))

(defn rule-map
  "Rules vector -> {name [[head-args body] ...]}."
  [rules]
  (reduce (fn [m [[rname & args] & body]]
            (update m rname (fnil conj []) [(vec args) (vec body)]))
          {}
          rules))

(declare expand-clauses)

(defn- expand-clause
  "Alternatives (vectors of clauses) of one clause."
  [rules counter seen clause]
  (cond
    (rule-call? rules clause)
    (let [[rname & args] clause]
      (when (contains? seen rname)
        (throw (ex-info "Recursive rules have no expanded form"
                        {:rule rname})))
      (vec
        (mapcat
          (fn [[head body]]
            (let [k        (swap! counter inc)
                  args     (map #(if (= '_ %)
                                   (symbol (str "?_" (swap! counter inc)))
                                   %)
                                args)
                  renamed  (fresh-vars body (set head) k)
                  bindings (zipmap head args)]
              (expand-clauses rules counter (conj seen rname)
                              (substitute renamed bindings))))
          (rules rname))))

    (and (seq? clause) (#{'not 'not-join} (first clause)))
    (let [[op & more] clause
          [vars body] (if (= 'not-join op) [(first more) (rest more)]
                          [nil more])
          alts        (expand-clauses rules counter seen body)]
      ;; not (A or B) = not A and not B. Lists match how a quoted query
      ;; reads.
      [(vec (for [alt alts]
              (if vars
                (apply list 'not-join vars alt)
                (apply list 'not alt))))])

    (and (seq? clause)
         (#{'or 'or-join} (first clause))
         (some #(rule-call? rules %) (tree-seq coll? seq clause)))
    (throw (ex-info "Rule calls inside or have no expanded form"
                    {:clause clause}))

    :else [[clause]]))

(defn- expand-clauses
  [rules counter seen clauses]
  (reduce (fn [alts clause]
            (vec (for [alt  alts
                       more (expand-clause rules counter seen clause)]
                   (into alt more))))
          [[]]
          clauses))

(defn expand
  "The expanded form of a map query: one rule-free query per combination of
  rule bodies. The rules input `%` is removed from :in."
  [query rules]
  (let [rules (rule-map rules)
        alts  (expand-clauses rules (atom 0) #{} (:where query))]
    (when (and (> (count alts) 1)
               (some query [:having :order-by :limit]))
      (throw (ex-info (str "Expanded unions cannot carry :having,"
                           " :order-by or :limit")
                      {:alternatives (count alts)})))
    (mapv (fn [alt]
            (assoc query
                   :in (vec (remove #{'%} (:in query)))
                   :where alt))
          alts)))

(defn- aggregate-op [element] (when (seq? element) (first element)))

(defn merge-union
  "Union the answers of an expanded query's alternatives. Aggregates merge
  as partials (count and sum add, min and max fold), which is exact because
  the alternatives' bodies are disjoint on the aggregated entities."
  [find answers]
  (let [ops (mapv aggregate-op find)]
    (if (every? nil? ops)
      (into #{} cat answers)
      (let [groups (reduce
                     (fn [m row]
                       (let [k (vec (keep-indexed #(when (nil? (ops %1)) %2)
                                                  row))
                             v (vec (keep-indexed #(when (ops %1) %2) row))]
                         (update m k
                                 (fn [acc]
                                   (if acc
                                     (mapv (fn [op a b]
                                             (case op
                                               (count sum) (+ a b)
                                               min (if (neg? (compare b a))
                                                     b a)
                                               max (if (pos? (compare b a))
                                                     b a)
                                               (throw
                                                 (ex-info
                                                   "Unmergeable aggregate"
                                                   {:aggregate op}))))
                                           (filter some? ops) acc v)
                                     v)))))
                     {}
                     (apply concat answers))]
        (set (for [[k v] groups]
               (loop [i  0
                      ks k
                      vs v
                      out []]
                 (if (= i (count ops))
                   out
                   (if (ops i)
                     (recur (inc i) ks (rest vs) (conj out (first vs)))
                     (recur (inc i) (rest ks) vs (conj out (first ks))))))))))))
