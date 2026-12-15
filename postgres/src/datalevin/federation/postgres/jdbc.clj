(ns datalevin.federation.postgres.jdbc
  "Private PostgreSQL transport. SQL and driver errors never enter diagnostics."
  (:require
   [clojure.string :as str]
   [datalevin.query.source :as spi]
   [datalevin.federation.fingerprint :as fp]
   [jsonista.core :as json])
  (:import
   [java.lang AutoCloseable]
   [java.sql Connection DriverManager PreparedStatement ResultSet SQLException
    Types]
   [java.util IdentityHashMap Properties]
   [java.util.concurrent ArrayBlockingQueue Callable Executor ExecutorService
    Future Semaphore ThreadFactory ThreadPoolExecutor TimeUnit TimeoutException]
   [org.postgresql.util PSQLException ServerErrorMessage]))

(defn fail!
  ([error phase] (fail! error phase nil))
  ([error phase data]
   (throw (ex-info "PostgreSQL query source failed"
                   (assoc data :error error :phase phase)))))

(defn ensure!
  [condition phase]
  (when-not condition (fail! :query-source/invalid phase)))

(defn identifier
  [s]
  (ensure! (and (string? s)
                (<= 1 (count s) 63)
                (not (str/includes? s "\u0000")))
           :mapping)
  (str "\"" (str/replace s "\"" "\"\"") "\""))

(defn relation
  [table]
  (ensure! (and (vector? table)
                (= 2 (count table)))
           :mapping)
  (str/join "." (map identifier table)))

(def ^:private threads
  (reify
    ThreadFactory
    (newThread [_ runnable]
      (doto (Thread. runnable "federation-postgres-connect")
        (.setDaemon true)))))

;; Bound both abandoned pool checkouts and queued work. A late connection is
;; closed by its checkout task, even if the driver ignores interruption.
(defonce ^:private ^ExecutorService connector
  (doto (ThreadPoolExecutor. 8
                             8
                             30
                             TimeUnit/SECONDS
                             (ArrayBlockingQueue. 16)
                             threads)
    (.allowCoreThreadTimeOut true)))

(def ^:private abort-executor
  (reify
    Executor
    (execute [_ runnable]
      (.start (doto (Thread. runnable "federation-postgres-abort")
                (.setDaemon true))))))

(defn abort!
  [^Connection conn]
  (when conn (try (.abort conn abort-executor) (catch Exception _ nil))))

(defn close!
  [resource]
  (when resource
    (try (.close ^AutoCloseable resource) (catch Exception _ nil))))

(defn profile!
  [profile]
  (let [profile (merge {:connect-timeout-ms 10000
                        :fetch-size 128
                        :max-row-bytes 16384
                        :fusion? true
                        :relational? true
                        :statistics? true
                        :filtered-statistics? true
                        :predicate-prefilters? true
                        :whole-query-mode :auto
                        :bound-join-mode :dependent}
                       profile)]
    (ensure! (= 1
                (count (filter some? ((juxt :jdbc-url :data-source) profile))))
             :profile)
    (when-let [url (:jdbc-url profile)]
      (ensure! (and (string? url)
                    (str/starts-with? url "jdbc:postgresql:"))
               :profile))
    (when-let [pool (:data-source profile)]
      (ensure! (instance? javax.sql.DataSource pool) :profile))
    (doseq [k [:connect-timeout-ms :max-row-bytes]]
      (ensure! (and (integer? (k profile))
                    (<= 1 (k profile) 1048576))
               :profile))
    (when (contains? profile :statement-timeout-ms)
      (let [ms (:statement-timeout-ms profile)]
        (ensure! (and (integer? ms)
                      (<= 1 ms Integer/MAX_VALUE))
                 :profile)))
    (ensure! (and (integer? (:fetch-size profile))
                  (<= 1 (:fetch-size profile) 4096)
                  (boolean? (:fusion? profile))
                  (boolean? (:relational? profile))
                  (boolean? (:statistics? profile))
                  (boolean? (:filtered-statistics? profile))
                  (boolean? (:predicate-prefilters? profile))
                  (#{:auto :sql :dependent} (:whole-query-mode profile))
                  (#{:dependent :protected-prefix} (:bound-join-mode profile))
                  (every? (fn [[k v]]
                            (and (string? k)
                                 (string? v)))
                          (:properties profile)))
             :profile)
    (when-let [role (:role profile)] (identifier role))
    (ensure! (and (or (nil? (:session-settings profile))
                      (map? (:session-settings profile)))
                  (<= (count (:session-settings profile)) 32)
                  (every? (fn [[k v]]
                            (and (string? k)
                                 (<= (count k) 63)
                                 (re-matches #"[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*"
                                             k)
                                 (string? v)
                                 (<= (count v) 4096)
                                 (not (str/includes? v "\u0000"))))
                          (:session-settings profile)))
             :profile)
    profile))

(defn check!
  [{:keys [control cancelled]}]
  (when control (spi/check-active! control))
  (when @cancelled (fail! :query-source/cancelled :execution)))

(defn- statement-timeout-ms
  [{:keys [profile control]}]
  (let [cap       (:statement-timeout-ms profile)
        remaining (when control (spi/remaining-time-ms control))]
    (if (some? remaining)
      ;; The control reports whole milliseconds rounded down. Let its
      ;; deadline fire before PostgreSQL's timeout when the invocation has
      ;; less time.
      (min (or cap Integer/MAX_VALUE)
           (inc (min remaining (dec Integer/MAX_VALUE))))
      (or cap 10000))))

(defn checkout-deadline
  "One deadline shared by admission and the primary checkout. A later validation
  checkout starts its own wait budget, under the same invocation deadline."
  [{:keys [profile] :as context}]
  (or (:checkout-deadline context)
      (+ (System/nanoTime) (* 1000000 (long (:connect-timeout-ms profile))))))

(defn- check-checkout!
  [context deadline]
  (check! context)
  (when (>= (System/nanoTime) deadline) (fail! :query/timeout :acquisition)))

;; Registry entries exist only while an acquisition owns or waits for the gate.
;; Pool identity matters even when DataSource implementations override equals.
(defonce ^:private ^IdentityHashMap pool-admissions (IdentityHashMap.))

(defn admit-acquisition!
  "Serialize acquisition phases sharing a DataSource before either can borrow
  a data connection. A validator may then borrow the second slot without another
  unvalidated acquisition holding it. Ready sessions execute outside this gate."
  [{:keys [profile control] :as context}]
  (when-let [pool (:data-source profile)]
    (let [deadline  (checkout-deadline context)
          _         (check-checkout! context deadline)
          token     (spi/reserve! control {:retained-bytes 2048})
          entry     (try (locking pool-admissions
                           (let [entry (or (.get pool-admissions pool)
                                           (let [entry {:semaphore
                                                        (Semaphore. 1 true)

                                                        :users (volatile! 0)}]
                                             (.put pool-admissions pool entry)
                                             entry))]
                             (vswap! (:users entry) inc)
                             entry))
                         (catch Throwable e (spi/release! token) (throw e)))
          ^Semaphore semaphore (:semaphore entry)
          acquired? (volatile! false)
          closed?   (atom false)
          release!  (fn []
                      (when (compare-and-set! closed? false true)
                        (try (when @acquired? (.release semaphore))
                             (locking pool-admissions
                               (when (zero? (vswap! (:users entry) dec))
                                 (.remove pool-admissions pool)))
                             (finally (spi/release! token)))))]
      (try (loop []
             (check-checkout! context deadline)
             (if (.tryAcquire semaphore 20 TimeUnit/MILLISECONDS)
               (do (vreset! acquired? true)
                   (check-checkout! context deadline)
                   (reify
                     AutoCloseable
                     (close [_] (release!))))
               (recur)))
           (catch Throwable e
             (release!)
             (if (instance? InterruptedException e)
               (do (.interrupt (Thread/currentThread))
                   (fail! :query-source/cancelled :acquisition))
               (throw e)))))))

(defn connect!
  [{:keys [profile] :as context}]
  (let [deadline (checkout-deadline context)
        _        (check-checkout! context deadline)
        result   (atom nil)
        task     (try (.submit
                        connector
                        ^Callable
                        (reify
                          Callable
                          (call [_]
                            (let [conn (if-let [pool (:data-source profile)]
                                         (.getConnection ^javax.sql.DataSource
                                                         pool)
                                         (let [props (Properties.)]
                                           (doseq [[k v] (:properties profile)]
                                             (.setProperty props k v))
                                           (.setProperty
                                             props
                                             "connectTimeout"
                                             (str (max 1
                                                       (quot
                                                         (+ 999
                                                            (:connect-timeout-ms
                                                              profile))
                                                         1000))))
                                           (DriverManager/getConnection
                                             (:jdbc-url profile)
                                             props)))]
                              (if (compare-and-set! result nil conn)
                                conn
                                (do (close! conn) nil))))))
                      (catch java.util.concurrent.RejectedExecutionException _
                        (fail! :query-source/limit :acquisition)))]
    (try (loop []
           (check-checkout! context deadline)
           (let [r (try [:done (.get ^Future task 20 TimeUnit/MILLISECONDS)]
                        (catch TimeoutException _ [:waiting]))]
             (if (= :waiting (first r))
               (recur)
               (do (check-checkout! context deadline) (second r)))))
         (catch Throwable e
           (let [old (first (swap-vals! result (constantly ::abandoned)))]
             (when (instance? Connection old) (close! old)))
           (.cancel ^Future task true)
           (if (instance? clojure.lang.ExceptionInfo e)
             (throw e)
             (let [cause (or (.getCause e) e)
                   state (when (instance? SQLException cause)
                           (.getSQLState ^SQLException cause))]
               (fail! (if (and state
                               (str/starts-with? state "28"))
                        :query-source/unauthorized
                        :query-source/provider)
                      :acquisition)))))))

(defn translate!
  [context phase ^SQLException error]
  (check! context)
  (let [state (.getSQLState error)]
    (if (= "57014" state)
      ;; PostgreSQL also uses 57014 for user and driver cancellations.
      ;; Expose only a fixed keyword when the server identifies its
      ;; statement timeout.
      (let [server (when (instance? PSQLException error)
                     (.getServerErrorMessage ^PSQLException error))]
        (fail! :query/timeout
               phase
               (when (and server
                          (= "canceling statement due to statement timeout"
                             (.getMessage ^ServerErrorMessage server)))
                 {:limit :statement-timeout})))
      (fail! (cond ;; numeric_value_out_of_range and division_by_zero from
                   ;; the server are arithmetic errors, as in core. pgjdbc
                   ;; raises 22003 itself for values it cannot decode, such
                   ;; as a numeric NaN; those stay invalid.
                   (and (#{"22003" "22012"} state)
                        (instance? PSQLException error)
                        (some? (.getServerErrorMessage
                                 ^PSQLException error)))
                   :query-source/arithmetic
                   (or (= "42501" state)
                       (and state
                            (str/starts-with? state "28")))
                   :query-source/unauthorized
                   (and state
                        (str/starts-with? state "22"))
                   :query-source/invalid
                   (or (#{"57P01" "57P02" "57P03"} state)
                       (and state
                            (str/starts-with? state "08")))
                   :query-source/snapshot-lost
                   (and state
                        (str/starts-with? state "42"))
                   :query-source/stale-definition
                   :else :query-source/provider)
             phase))))

(defn request!
  "Admit a real round trip. The callback fully consumes its bounded result.
  Options {:continuation? true} mark the next page of an open portal, which
  observes concurrency and rate but is not counted as an external request."
  ([context phase f] (request! context phase f nil))
  ([{:keys [limiter metrics] :as context} phase f options]
    (check! context)
    (let [started (when (:request-observation context) (System/nanoTime))
          permit  (when limiter (spi/acquire-request! limiter options))]
      (when metrics (swap! metrics update :external-requests inc))
      (try (let [result (f)]
             (check! context)
             result)
           (catch SQLException e (translate! context phase e))
           (finally (when started
                      (swap! (:request-observation context)
                        #(->
                           %
                           (update :count inc)
                           (update :elapsed-ns
                                   + (- (System/nanoTime) started)))))
                    (close! permit))))))

(defn- query-timeout!
  "Keep the driver as a fallback and give the server time to report its
  reason before the driver's whole-second cancellation can race it."
  [context ^PreparedStatement stmt]
  (.setQueryTimeout stmt
                    (int (inc (quot (+ 999 (statement-timeout-ms context))
                                    1000)))))

(defn untyped
  "A parameter sent as text of unspecified type. A `?::type` cast then types
  it once, as a typed parameter would be; a varchar parameter would instead
  be cast on every row. It stays a plain value, so plans may hold it."
  [text]
  [::untyped text])

(defn statement
  ^PreparedStatement [{:keys [connection] :as context} sql params]
  (let [stmt (.prepareStatement ^Connection connection sql)]
    (try
      (query-timeout! context stmt)
      (doseq [[i x] (map-indexed vector params)]
        (if (and (vector? x) (= ::untyped (first x)))
          (.setObject stmt (inc (int i)) (second x) Types/OTHER)
          (.setObject stmt (inc (int i)) x)))
      stmt
      (catch Throwable e (close! stmt) (throw e)))))

(defn execute!
  [context phase sql params]
  (request! context
            phase
            #(with-open [stmt (statement context sql params)] (.execute stmt))))

(defn- read-rows
  [context phase ^PreparedStatement stmt read-row maximum]
  (with-open [rs (.executeQuery stmt)]
    (loop [out (transient [])]
      (check! context)
      (if (.next rs)
        (do (when (>= (count out) maximum) (fail! :query-source/limit phase))
            (recur (conj! out (read-row rs))))
        (persistent! out)))))

(defn query!
  ([context phase sql params read-row]
   (query! context phase sql params read-row 2048 nil))
  ([context phase sql params read-row maximum fetch-size]
   (query! context phase sql params read-row maximum fetch-size nil))
  ([context phase sql params read-row maximum fetch-size options]
   (request! context
             phase
             #(with-open [stmt (statement context sql params)]
                (when (some? fetch-size) (.setFetchSize stmt (int fetch-size)))
                (read-rows context phase stmt read-row maximum))
             options)))

(defn query-statement!
  "Run a statement the caller owns and reuses, such as a repeated FETCH.
  `prepare` returns it inside the request, so preparation errors are
  translated. Each run resets the timeout to the time left now."
  ([context phase prepare read-row maximum]
   (query-statement! context phase prepare read-row maximum nil))
  ([context phase prepare read-row maximum options]
   (request! context
             phase
             #(let [stmt (prepare)]
                (query-timeout! context stmt)
                (read-rows context phase stmt read-row maximum))
             options)))

(defn begin!
  "Establish one transaction-local authorization and decoding context."
  [{:keys [connection profile] :as context}]
  (ensure! (.getAutoCommit ^Connection connection) :acquisition)
  (.setReadOnly ^Connection connection true)
  (.setAutoCommit ^Connection connection false)
  (execute! context
            :acquisition
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
            [])
  (execute! context :acquisition "SET LOCAL search_path = pg_catalog" [])
  (execute! context
            :acquisition
            (str "SET LOCAL statement_timeout = "
                 (statement-timeout-ms context))
            [])
  (execute! context :acquisition "SET LOCAL row_security = on" [])
  (execute! context :acquisition "SET LOCAL IntervalStyle = iso_8601" [])
  (when-let [role (:role profile)]
    (execute! context
              :acquisition
              (str "SET LOCAL ROLE " (identifier role))
              []))
  (execute! context
            :acquisition
            "SET LOCAL standard_conforming_strings = on"
            [])
  (doseq [[k v] (sort (:session-settings profile))]
    (execute!
      context
      :acquisition
      (str "SET LOCAL " (identifier k) " = '" (str/replace v "'" "''") "'")
      [])))

(defn try-lock!
  [context relations]
  ;; A permission error aborts the transaction. Recover only that error,
  ;; without
  ;; losing the authorized transaction or hiding timeouts/definition
  ;; failures.
  (if (empty? relations)
    true
    (do (execute! context :acquisition "SAVEPOINT dtlv_relation_locks" [])
        (try (doseq [{:keys [kind table]} relations]
               (execute! context
                         :acquisition
                         (str "LOCK TABLE "
                              (when (= "r" kind) "ONLY ")
                              (relation table)
                              " IN ACCESS SHARE MODE")
                         []))
             (execute! context
                       :acquisition
                       "RELEASE SAVEPOINT dtlv_relation_locks"
                       [])
             true
             (catch clojure.lang.ExceptionInfo e
               (if (= :query-source/unauthorized (:error (ex-data e)))
                 (do (execute! context
                               :acquisition
                               "ROLLBACK TO SAVEPOINT dtlv_relation_locks"
                               [])
                     (execute! context
                               :acquisition
                               "RELEASE SAVEPOINT dtlv_relation_locks"
                               [])
                     false)
                 (throw e)))))))

(defn column-snapshot!
  "Fingerprint mapped column identity and storage expressions in this snapshot.
  Attribute numbers detect a same-name drop/add that has unchanged public
  types."
  [context relations]
  (let [columns (vec
                  (distinct
                    (mapcat
                      (fn [accepted]
                        (map #(vector (get-in accepted [:requirements :oid]) %)
                             (keys (get-in accepted [:requirements :columns]))))
                      relations)))
        _       (when (> (* 2 (count columns)) 65535)
                  (fail! :query-source/limit :acquisition))]
    (first
      (query!
        context
        :acquisition
        (str
          "WITH used(oid,name) AS (VALUES "
          (str/join "," (repeat (count columns) "(?::oid,?::text)"))
          ") "
          (str "SELECT "
               "encode(sha256(convert_to(COALESCE(jsonb_agg(jsonb_build_array(")
          (str "u.oid,u.name,a.attnum,a.atttypid,a.atttypmod,a.attnotnull,a.att"
               "collation,d.adbin::text) ")
          (str "ORDER BY u.oid,u.name COLLATE "
               "pg_catalog.\"C\")::text,'[]'),'UTF8')),'hex') FROM used u ")
          (str "LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid=u.oid AND "
               "a.attname::text=u.name COLLATE pg_catalog.\"C\" AND a.attnum>0 "
               "AND NOT a.attisdropped ")
          (str "LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid=a.attrelid AND "
               "d.adnum=a.attnum"))
        (vec (mapcat identity columns))
        #(.getString ^ResultSet % 1)))))

(declare relation-dependencies!)

(defn verify-snapshot!
  "Reject physical rewrites that committed after the read snapshot but before
  all read relations were locked. Call only after relation locks and catalog
  verification; an ordinary view can read a materialized-view dependency."
  ([context oids] (verify-snapshot! context oids false))
  ([context oids include-tables?]
   (let
     [changed?
      (first
        (query!
          context
          :acquisition
          (str
            "WITH RECURSIVE reads(oid) AS (VALUES "
            (str/join "," (repeat (count oids) "(?::oid)"))
            " UNION "
            (str "SELECT d.oid FROM reads r JOIN pg_catalog.pg_class c ON "
                 "c.oid=r.oid ")
            "CROSS JOIN LATERAL ("
            "SELECT dep.refobjid AS oid FROM pg_catalog.pg_rewrite w "
            (str "JOIN pg_catalog.pg_depend dep ON "
                 "dep.classid='pg_rewrite'::regclass AND dep.objid=w.oid ")
            (str "AND dep.refclassid='pg_class'::regclass WHERE c.relkind='v' "
                 "AND w.ev_class=c.oid ")
            (str "UNION SELECT inhrelid FROM pg_catalog.pg_inherits WHERE "
                 "c.relkind='p' AND inhparent=c.oid")
            (str ") d) SELECT EXISTS (SELECT 1 FROM reads JOIN "
                 "pg_catalog.pg_class c USING(oid) ")
            "WHERE "
            (if include-tables?
              "c.relkind IN ('r','m') AND c.relfilenode<>0"
              "c.relkind='m'")
            (str " AND c.relfilenode IS DISTINCT FROM "
                 "pg_catalog.pg_relation_filenode(c.oid))"))
          oids
          #(.getBoolean ^ResultSet % 1)))]
     ;; pg_class obeys the transaction's MVCC snapshot;
     ;; pg_relation_filenode consults the current catalog cache. Held
     ;; ACCESS SHARE locks stabilize storage now. Column-grant fallback
     ;; reads can freeze a snapshot before later ordinary locks, so include
     ;; those tables in that case. Mapped system catalogs have no
     ;; snapshot-visible file number to compare this way.
     (when changed? (fail! :query-source/snapshot-lost :acquisition)))))

(defn- dependency-ctes
  [roots]
  (str
    "WITH RECURSIVE rels(oid) AS (" roots
    " UNION "
    (str "SELECT d.refobjid FROM rels r JOIN pg_catalog.pg_rewrite w ON "
         "w.ev_class=r.oid ")
    (str "JOIN pg_catalog.pg_depend d ON d.classid='pg_rewrite'::regclass AND "
         "d.objid=w.oid ")
    "AND d.refclassid='pg_class'::regclass), "
    "functions(oid) AS (SELECT DISTINCT d.refobjid FROM pg_catalog.pg_depend d "
    "WHERE d.refclassid='pg_proc'::regclass "
    (str "AND ((d.classid='pg_rewrite'::regclass AND d.objid IN (SELECT w.oid "
         "FROM pg_catalog.pg_rewrite w JOIN rels r ON r.oid=w.ev_class)) ")
    (str "OR (d.classid='pg_policy'::regclass AND d.objid IN (SELECT q.oid "
         "FROM pg_catalog.pg_policy q JOIN rels r ON r.oid=q.polrelid)))) ")))

(defn function-snapshot!
  "Fingerprint the function catalog rows covered by accepted dependency checks,
  including tuple versions so replacing then restoring a body cannot pass.
  Bodies and object names remain inside PostgreSQL."
  [context oids]
  (first
    (query!
      context
      :acquisition
      (str
        (dependency-ctes (str "VALUES "
                              (str/join "," (repeat (count oids) "(?::oid)"))))
        "SELECT count(*), encode(sha256(convert_to(COALESCE(jsonb_agg("
        (str "jsonb_build_array(p.oid,p.xmin::text,p.ctid::text,to_jsonb(p)) "
             "ORDER BY p.oid)::text,'[]'),'UTF8')),'hex') ")
        "FROM functions f JOIN pg_catalog.pg_proc p ON p.oid=f.oid")
      oids
      (fn [^ResultSet r]
        {:count (.getLong r 1) :fingerprint (.getString r 2)}))))

(defn restart!
  "Finish a fully captured data snapshot and start fresh catalog verification.
  Never call while any relation still needs SQL reads from the old snapshot."
  [{:keys [connection] :as context}]
  (request! context :acquisition #(.rollback ^Connection connection))
  (.setAutoCommit ^Connection connection true)
  (begin! context))

(defn- security!
  [context oid]
  (let
    [names (vec (sort (keys (get-in context [:profile :session-settings]))))
     auth
     (first
       (query!
         context
         :discovery
         (str
           "SELECT current_user, session_user, row_security_active(?::oid), "
           (str "(SELECT "
                "jsonb_agg(jsonb_build_array(oid,rolsuper,rolinherit,rolbypassr"
                "ls,rolconfig) ORDER BY oid)::text FROM pg_catalog.pg_roles ")
           "WHERE pg_has_role(current_user, oid, 'USAGE'))")
         [oid]
         (fn [^ResultSet r]
           {:role (.getString r 1)
            :session-user (.getString r 2)
            :active? (.getBoolean r 3)
            :memberships (.getString r 4)})))

     policies
     (query!
       context
       :discovery
       (str "SELECT polname, polcmd::text, polpermissive, polroles::text, "
            "pg_get_expr(polqual,polrelid),pg_get_expr(polwithcheck,polrelid) "
            "FROM pg_catalog.pg_policy WHERE polrelid=?::oid ORDER BY polname")
       [oid]
       (fn [^ResultSet r] (mapv #(.getString r (int %)) (range 1 7))))]
    {:authorization
     {:role (:role auth)
      :session-user (:session-user auth)
      :memberships (fp/fingerprint :definition (:memberships auth))
      :context-id (get-in context [:profile :compute-context-id])
      :setting-names names
      :settings (fp/fingerprint :definition
                                (select-keys
                                  (get-in context [:profile :session-settings])
                                  names))}

     :active? (:active? auth)
     :policies (fp/fingerprint :definition policies)
     :dependencies (relation-dependencies! context oid)}))

(defn- relation-dependencies!
  [context oid]
  ;; Follow nested views, fingerprinting catalog-visible relations,
  ;; policies, and directly referenced functions. SQL text stays inside
  ;; PostgreSQL.
  (first
    (query!
      context
      :discovery
      (str
        (dependency-ctes "SELECT ?::oid")
        ", objects AS (SELECT 'r' AS kind,c.oid::bigint AS oid, "
        (str "jsonb_build_array(c.relkind,c.relowner,c.reloptions,c.relrowsecur"
             "ity,c.relforcerowsecurity, ")
        "CASE WHEN c.relkind IN ('v','m') THEN pg_get_viewdef(c.oid,true) END, "
        (str "(SELECT "
             "jsonb_agg(jsonb_build_array(a.attnum,a.attname,a.atttypid,a.attty"
             "pmod,a.attnotnull,a.attisdropped) ORDER BY a.attnum) ")
        (str "FROM pg_catalog.pg_attribute a WHERE a.attrelid=c.oid AND "
             "a.attnum>0), ")
        (str "(SELECT jsonb_agg(to_jsonb(p) ORDER BY p.polname) FROM "
             "pg_catalog.pg_policy p WHERE p.polrelid=c.oid)) AS definition ")
        "FROM rels JOIN pg_catalog.pg_class c USING(oid) UNION "
        (str "SELECT 'f',p.oid::bigint,to_jsonb(p) FROM functions f JOIN "
             "pg_catalog.pg_proc p ON p.oid=f.oid) ")
        (str "SELECT "
             "encode(sha256(convert_to(jsonb_agg(jsonb_build_array(kind,oid,def"
             "inition) ORDER BY kind,oid)::text,'UTF8')),'hex') FROM objects"))
      [oid]
      (fn [^ResultSet r] (.getString r 1)))))

(defn catalog!
  "Inspect a named relation and its key, enum, view, and authorization
  contracts."
  ([context table] (catalog! context table nil))
  ([context table statistics-columns]
   (relation table)
   (when statistics-columns
     (ensure! (and (vector? statistics-columns)
                   (<= 1 (count statistics-columns) 1600)
                   (every? string? statistics-columns))
              :discovery))
   (let
     [[schema name] table
      statistics-set (set statistics-columns)
      tables
      (query!
        context
        :discovery
        (str
          (str "SELECT c.oid::bigint, c.relkind::text, c.relrowsecurity, "
               "current_database(), ?::regclass::oid::bigint")
          (when statistics-columns ", c.reltuples::float8")
          " "
          (str "FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON "
               "n.oid=c.relnamespace ")
          "WHERE n.nspname=? AND c.relname=?")
        [(relation table) schema name]
        (fn [^ResultSet r]
          (when-not (= (.getLong r 1) (.getLong r 5))
            (fail! :query-source/stale-definition :acquisition))
          (cond-> {:oid (.getLong r 1)
                   :kind (.getString r 2)
                   :row-security? (.getBoolean r 3)
                   :database (.getString r 4)}
            statistics-columns (assoc ::rows (.getDouble r 6)))))

      _ (ensure! (= 1 (count tables)) :discovery)
      info (first tables)
      columns
      (query!
        context
        :discovery
        (str
          (str "SELECT a.attname, t.typname, a.atttypid::bigint, a.atttypmod, "
               "a.attnotnull, ")
          "a.attcollation::bigint, t.typtype::text, n.nspname, "
          (str "(SELECT array_agg(e.enumlabel ORDER BY e.enumsortorder) FROM "
               "pg_catalog.pg_enum e WHERE e.enumtypid=t.oid)")
          (when statistics-columns
            ", s.null_frac::float8, s.n_distinct::float8")
          " "
          "FROM pg_catalog.pg_attribute a "
          (str "JOIN pg_catalog.pg_type t ON t.oid=a.atttypid JOIN "
               "pg_catalog.pg_namespace n ON n.oid=t.typnamespace ")
          (when statistics-columns
            (str
              (str "LEFT JOIN pg_catalog.pg_stats s ON s.schemaname=? AND "
                   "s.tablename=? ")
              "AND s.attname=a.attname AND NOT s.inherited AND s.attname IN ("
              (str/join "," (repeat (count statistics-columns) "?"))
              ") "))
          (str "WHERE a.attrelid=?::oid AND a.attnum>0 AND NOT a.attisdropped "
               "ORDER BY a.attnum"))
        (if statistics-columns
          (into [schema name] (concat statistics-columns [(:oid info)]))
          [(:oid info)])
        (fn [^ResultSet r]
          (cond-> [(.getString r 1)
                   (cond-> {:type (.getString r 2)
                            :type-id (.getLong r 3)
                            :modifier (.getInt r 4)
                            :not-null? (.getBoolean r 5)
                            :collation (.getLong r 6)}
                     (= "e" (.getString r 7))
                     (assoc :enum
                            {:schema (.getString r 8)
                             :name (.getString r 2)
                             :labels (let [a (.getArray r 9)]
                                       (try (vec (.getArray a))
                                            (finally (.free a))))}))]
            statistics-columns (conj {:null-fraction (.getObject r 10)
                                      :distinct (.getObject r 11)}))))

      keys
      (query!
        context
        :discovery
        (str
          (str "SELECT a.attname, c.condeferrable, c.convalidated FROM "
               "pg_catalog.pg_constraint c ")
          "CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY k(attnum, ord) "
          (str "JOIN pg_catalog.pg_attribute a ON a.attrelid=c.conrelid AND "
               "a.attnum=k.attnum ")
          "WHERE c.conrelid=?::oid AND c.contype='p' ORDER BY k.ord")
        [(:oid info)]
        (fn [^ResultSet r]
          {:column (.getString r 1)
           :deferred? (.getBoolean r 2)
           :validated? (.getBoolean r 3)}))

      ;; Columns that lead a valid index, so a lookup by them need not scan.
      ;; A view has no indexes of its own: unknown, not none.
      leading
      (when (and statistics-columns (#{"r" "p" "m"} (:kind info)))
        (set (query!
               context
               :discovery
               (str "SELECT a.attname FROM pg_catalog.pg_index i "
                    "JOIN pg_catalog.pg_attribute a ON a.attrelid=i.indrelid "
                    "AND a.attnum=i.indkey[0] "
                    "WHERE i.indrelid=?::oid AND i.indisvalid")
               [(:oid info)]
               (fn [^ResultSet r] (.getString r 1)))))

      security (when (or (:row-security? info) (#{"v" "m"} (:kind info)))
                 (security! context (:oid info)))]
     (cond-> (assoc (dissoc info ::rows)
                    :table table
                    :columns (into (sorted-map) (map #(subvec % 0 2)) columns)
                    :primary-key keys)
       statistics-columns
       (assoc :statistics
              {:rows (let [n (::rows info)]
                       (when (and (Double/isFinite (double n))
                                  (not (neg? n)))
                         n))
               :columns (into {}
                              (keep (fn [[column _ stats]]
                                      (when (statistics-set column)
                                        [column stats])))
                              columns)
               :leading-columns leading
               :observed-at-ms (System/currentTimeMillis)})
       (or (:row-security? info) (#{"v" "m"} (:kind info))) (assoc :security
                                                                   security)
       (#{"v" "m"} (:kind info))
       (assoc
         :view
         (assoc
           (first
             (query!
               context
               :discovery
               (str
                 (str "SELECT "
                      "encode(sha256(convert_to(pg_get_viewdef(oid,true),'UTF8'"
                      ")),'hex'), relowner::bigint, ")
                 (str "reloptions::text, relispopulated FROM "
                      "pg_catalog.pg_class WHERE oid=?::oid"))
               [(:oid info)]
               (fn [^ResultSet r]
                 {:definition (.getString r 1)
                  :owner (.getLong r 2)
                  :options (.getString r 3)
                  :populated? (.getBoolean r 4)})))
           :dependencies
           (:dependencies security)))))))

(defn statistics!
  "Read bounded scalar planner statistics for mapped columns of one ordinary
  table. No values or histograms are read. RLS/captured relations are excluded
  by
  the caller. Missing ANALYZE or column privileges leave statistics unknown."
  [context accepted]
  (:statistics (catalog! context
                         (get-in accepted [:requirements :table])
                         (vec (keys (get-in accepted
                                            [:requirements :columns]))))))

(defn- explain-text
  [context ^ResultSet rs]
  (with-open [reader (.getCharacterStream rs 1)]
    (let [buffer (char-array 1024)
          output (StringBuilder.)]
      (loop []
        (check! context)
        (let [n (.read ^java.io.Reader reader buffer)]
          (cond (= n -1) (str output)
                (> (+ (.length output) n) 65536) nil
                :else (do (.append output buffer 0 n) (recur))))))))

(defn- receiver-rows
  [plan]
  (letfn [(visit [node scale]
                 (let [rows        (double (get node "Plan Rows"))
                       children    (remove #(#{"SubPlan" "InitPlan"}
                                              (get % "Parent Relationship"))
                                           (get node "Plans"))
                       scale-child (if (and (#{"Gather" "Gather Merge"}
                                             (get node "Node Type"))
                                            (seq children))
                                     (* scale
                                        (/ rows
                                           (max 1.0
                                                (double (get (first children)
                                                             "Plan Rows")))))
                                     scale)]
                   (if (or (get node "Join Type") (get node "Relation Name"))
                     (* rows scale)
                     (some #(visit % scale-child) children))))]
         (or (visit plan 1.0) (double (get plan "Plan Rows")))))

(defn explain-size!
  "Get PostgreSQL's estimated returned rows without running the supplied SELECT.
  Oversized/missing plans decline estimation. SQL and plan text stay private."
  ([context query] (explain-size! context query false))
  ([context {:keys [sql params]} work?]
   (when-let [text (first (query! context
                                  :acquisition
                                  (str "EXPLAIN (ANALYZE FALSE, FORMAT JSON) "
                                       sql)
                                  params
                                  #(explain-text context %)))]
     (let [plan  (get-in (json/read-value text) [0 "Plan"])
           rows  (get plan "Plan Rows")
           width (get plan "Plan Width")]
       (when (every? #(and (number? %)
                           (Double/isFinite (double %))
                           (not (neg? %)))
                     [rows width])
         (cond-> {:rows (double rows) :row-bytes (double width)}
           work? (assoc :source-cost (get plan "Total Cost")
                        :startup-cost (get plan "Startup Cost")
                        :join-rows (receiver-rows plan))))))))

(defn explain-rows! [context query] (:rows (explain-size! context query)))

(defn sample-fanout!
  "Run a small key-domain diagnostic under a local timeout. Rollback to the
  savepoint restores both the snapshot transaction and its statement timeout."
  [context {:keys [sql params stages]} budget-ms]
  (let [start   (System/nanoTime)
        timeout (min budget-ms (statement-timeout-ms context))]
    (when (pos? timeout)
      (execute! context
                :planning
                (str "SAVEPOINT dtlv_fanout; SET LOCAL statement_timeout = "
                     (long timeout))
                [])
      (try
        (when (< (- (System/nanoTime) start) (* 1000000 (long timeout)))
          (query! context
                  :planning
                  sql
                  params
                  (fn [^ResultSet rs]
                    (let [i (.getInt rs 1)]
                      [i (.getDouble rs 2) (.getDouble rs 3) (nth stages i)]))
                  65
                  nil))
        (catch clojure.lang.ExceptionInfo e
          (check! context)
          (when-not (= :query/timeout (:error (ex-data e))) (throw e)))
        (finally
          (execute!
            context
            :planning
            "ROLLBACK TO SAVEPOINT dtlv_fanout; RELEASE SAVEPOINT dtlv_fanout"
            []))))))
