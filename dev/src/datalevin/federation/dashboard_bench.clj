(ns datalevin.federation.dashboard-bench
  "Deterministic retail dashboard over SQLite, DuckDB and tech.ml.dataset."
  (:refer-clojure :exclude [run!])
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [datalevin.core :as d]
   [datalevin.federation.duckdb :as duckdb]
   [datalevin.federation.postgres-job :as job]
   [datalevin.federation.postgres-job-suite :as suite]
   [datalevin.federation.sqlite :as sqlite]
   [datalevin.federation.tmd :as tmd]
   [datalevin.query.source.control :as control]
   [tech.v3.dataset :as ds])
  (:import
   [java.nio.file Files]
   [java.nio.file.attribute FileAttribute]
   [java.sql DriverManager]))

(def ^:private defaults
  {:orders 128
   :warmups 1
   :samples 3
   :timeout-ms 30000
   :explain? true
   :limits {:external-requests 65536}})

(defn- options!
  [opts]
  (let [{:keys [orders warmups samples timeout-ms explain? limits] :as options}
        (cond-> (merge defaults opts)
          (map? (:limits opts)) (update :limits #(merge (:limits defaults) %)))]
    (when-not (and (map? opts)
                   (every? (set (keys defaults)) (keys opts))
                   (pos-int? orders)
                   (nat-int? warmups)
                   (pos-int? samples)
                   (pos-int? timeout-ms)
                   (boolean? explain?)
                   (map? limits)
                   (every? (set (keys control/default-limits)) (keys limits))
                   (every? nat-int? (vals limits)))
      (throw (ex-info "Invalid dashboard benchmark options" {})))
    options))

(defn- fixture
  [n]
  {:orders (mapv (fn [id] [id (mod id 12) (mod id 30)
                           (if (zero? (mod id 7)) "cancelled" "paid")])
                 (range 1 (inc n)))
   :lines (mapv (fn [i] [(inc i) (inc (quot i 3)) (mod (* 31 i) 64)
                         (+ 500 (* 100 (mod i 17)))])
                (range (* 3 n)))
   :products (mapv (fn [id] [id
                             (nth ["garden" "hardware" "lighting" "paint"]
                                  (mod id 4))])
                   (range 64))})

(defn- write-table!
  [url ddl insert rows]
  (with-open [conn (DriverManager/getConnection url)]
    (.setAutoCommit conn false)
    (with-open [stmt (.createStatement conn)] (.execute stmt ddl))
    (with-open [stmt (.prepareStatement conn insert)]
      (doseq [batch (partition-all 1024 rows)]
        (doseq [row batch]
          (doseq [[i v] (map-indexed vector row)] (.setObject stmt (inc i) v))
          (.addBatch stmt))
        (.executeBatch stmt)))
    (.commit conn)))

(defn- sql-source
  [discover accept source path table source-id attributes]
  (let [profile {:path (str path)
                 :compute-context-id (keyword "dashboard" table)}
        mapping (accept (discover profile ["main" table])
                        {:source-instance-id source-id
                         :relation-id (keyword "dashboard" table)
                         :identity-attribute (keyword table "id")
                         :attributes attributes})]
    (source mapping profile)))

(defn- product-source
  [dataset]
  (tmd/source
    (tmd/accept-mapping
      {:source-instance-id #uuid "f3c1795e-9d1e-479b-b941-5068de95bd4c"
       :relation-id :dashboard/products
       :identity-attribute :product/id
       :key [{:column :id :type :long}]
       :attributes {:product/category {:column :category :type :string}}})
    {:dataset dataset :compute-context-id :dashboard/products}))

(def ^:private order-count-query
  '{:find [?store (count ?id)]
    :in [$orders ?start ?end]
    :where [[$orders ?order :orders/status "paid"]
            [$orders ?order :orders/day ?day] [(<= ?start ?day ?end)]
            [$orders ?order :orders/store ?store]
            [$orders ?order :orders/id ?id]]})

(def ^:private revenue-query
  '{:find [?category (sum ?cents)]
    :with [?line]
    :in [$orders $lines $products ?start ?end]
    :where
    [[$orders ?order :orders/status "paid"] [$orders ?order :orders/day ?day]
     [(<= ?start ?day ?end)] [$orders ?order :orders/id ?id]
     [$lines ?line :lines/order ?id] [$lines ?line :lines/product ?sku]
     [$lines ?line :lines/cents ?cents] [$products ?product :product/id ?sku]
     [$products ?product :product/category ?category]]})

(def ^:private order-detail-query
  '{:find [?store ?line-id ?category ?cents]
    :in [$orders $lines $products ?id]
    :where
    [[$orders ?order :orders/id ?id] [$orders ?order :orders/store ?store]
     [$lines ?line :lines/order ?id] [$lines ?line :lines/id ?line-id]
     [$lines ?line :lines/product ?sku] [$lines ?line :lines/cents ?cents]
     [$products ?product :product/id ?sku]
     [$products ?product :product/category ?category]]})

(defn- cards
  [{:keys [orders lines products]} [order-source line-source products-source]]
  (let [start      0
        end        6
        id         1
        selected   (into {}
                         (keep (fn [[id store day status]]
                                 (when (and (= "paid" status)
                                            (<= start day end))
                                   [id store])))
                         orders)
        categories (into {} products)
        revenue    (reduce (fn [totals [_ order-id sku cents]]
                             (if (contains? selected order-id)
                               (update totals (categories sku) (fnil + 0) cents)
                               totals))
                           {}
                           lines)
        detail     (into #{}
                         (keep (fn [[line-id order-id sku cents]]
                                 (when (= id order-id)
                                   [(second (first orders)) line-id
                                    (categories sku) cents])))
                         lines)
        sources    [order-source line-source products-source]]
    [{:id :paid-orders-by-store
      :query order-count-query
      :args [order-source start end]
      :parameters [start end]
      :expected (into #{} (map vec) (frequencies (vals selected)))}
     {:id :revenue-by-category
      :query revenue-query
      :args (into sources [start end])
      :parameters [start end]
      :expected (into #{} (map vec) revenue)}
     {:id :order-detail
      :query order-detail-query
      :args (conj sources id)
      :parameters [id]
      :expected detail}]))

(defn- measure-card
  [{:keys [id query args parameters expected]} options]
  (let [query         (assoc query
                             :timeout (:timeout-ms options)
                             :query-source {:limits (:limits options)})
        expected-hash (job/digest expected)
        measure       #(let [sample (suite/attempt
                                      (fn [] (set (apply d/q query args))))]
                         (if (= :ok (:status sample))
                           (let [rows (:result sample)]
                             (assoc (dissoc sample :result)
                                    :status (if (= rows expected) :ok :mismatch)
                                    :rows (count rows)
                                    :sha256 (job/digest rows)))
                           sample))
        warmups       (vec (repeatedly (:warmups options) measure))
        samples       (vec (repeatedly (:samples options) measure))
        ok?           (every? #(= :ok (:status %)) (concat warmups samples))]
    (cond-> {:id id
             :query query
             :parameters parameters
             :expected-rows (count expected)
             :expected-sha256 expected-hash
             :status (if ok? :ok :incomplete)
             :warmups warmups
             :samples samples}
      (and ok?
           (:explain? options))
      (assoc :executed-plan (suite/executed-plan! query args)))))

(defn- timed
  [f]
  (let [start  (System/nanoTime)
        result (f)]
    {:result result :ns (- (System/nanoTime) start)}))

(defn run!
  [opts output]
  (let [options     (options! opts)
        _           (when (.exists (io/file output))
                      (throw (ex-info "Dashboard report path already exists"
                                      {})))
        temp        (.toFile (Files/createTempDirectory
                               "federation-dashboard-"
                               (make-array FileAttribute 0)))
        orders-path (io/file temp "orders.sqlite")
        lines-path  (io/file temp "lines.duckdb")]
    (try
      (let
        [{data :result generate-ns :ns} (timed #(fixture (:orders options)))
         sqlite-load
         (timed
           #(write-table!
              (str "jdbc:sqlite:" orders-path)
              (str "CREATE TABLE orders (id INTEGER PRIMARY KEY, store "
                   "INTEGER, day INTEGER, status TEXT)")
              "INSERT INTO orders VALUES (?, ?, ?, ?)"
              (:orders data)))

         duckdb-load
         (timed
           #(write-table!
              (str "jdbc:duckdb:" lines-path)
              (str "CREATE TABLE lines (id BIGINT PRIMARY KEY, order_id "
                   "BIGINT, sku BIGINT, cents BIGINT)")
              "INSERT INTO lines VALUES (?, ?, ?, ?)"
              (:lines data)))

         {dataset :result tmd-build-ns :ns}
         (timed #(ds/->dataset {:id (mapv first (:products data))
                                :category (mapv second (:products data))}))

         sqlite-setup (timed #(sql-source
                                sqlite/discover
                                sqlite/accept-mapping
                                sqlite/source
                                orders-path
                                "orders"
                                #uuid "cb20897b-b3fb-4fe0-a609-06036dc718ae"
                                {:orders/store "store"
                                 :orders/day "day"
                                 :orders/status "status"}))
         duckdb-setup (timed #(sql-source
                                duckdb/discover
                                duckdb/accept-mapping
                                duckdb/source
                                lines-path
                                "lines"
                                #uuid "52a911fe-e075-46b6-8da0-41c02dcc03ae"
                                {:lines/order "order_id"
                                 :lines/product "sku"
                                 :lines/cents "cents"}))
         tmd-setup (timed #(product-source dataset))
         work (cards data (mapv :result [sqlite-setup duckdb-setup tmd-setup]))
         results (mapv #(measure-card % options) work)
         report
         {:format-version 1
          :workload :retail-dashboard
          :options options
          :status (if (every? #(= :ok (:status %)) results) :ok :incomplete)
          :effective-limits (merge control/default-limits (:limits options))
          :environment {:java (System/getProperty "java.version")
                        :os (System/getProperty "os.name")
                        :arch (System/getProperty "os.arch")}
          :row-counts (update-vals data count)
          :setup-ns {:fixture generate-ns
                     :sqlite-load (:ns sqlite-load)
                     :duckdb-load (:ns duckdb-load)
                     :tmd-build tmd-build-ns
                     :sqlite-source (:ns sqlite-setup)
                     :duckdb-source (:ns duckdb-setup)
                     :tmd-source (:ns tmd-setup)}
          :timing-scope
          :client-wall-including-acquisition-planning-execution-and-close

          :results results}]
        (suite/write-report! output report)
        report)
      (finally (doseq [file (reverse (file-seq temp))]
                 (Files/deleteIfExists (.toPath ^java.io.File file)))))))

(defn -main
  [opts output]
  (when-not (and opts
                 output)
    (throw (ex-info "Pass EDN options and an output path" {})))
  (try (let [report (run! (edn/read-string opts) output)]
         (prn (mapv #(select-keys % [:id :status :expected-rows])
                    (:results report)))
         (when-not (= :ok (:status report))
           (throw (ex-info "Dashboard benchmark did not verify all samples"
                           {}))))
       (finally (shutdown-agents))))
