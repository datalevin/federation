(ns datalevin.federation.cards.generate
  "Build the Cards sources, exports, oracle tables and native dimensions."
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [datalevin.core :as d]
   [datalevin.federation.cards.normalize :as n])
  (:import
   [java.io BufferedReader Writer]
   [java.nio.charset StandardCharsets]
   [java.sql Connection DriverManager PreparedStatement ResultSet]
   [java.time LocalDate LocalDateTime]
   [java.util HashMap Random]
   [org.postgresql.copy CopyIn CopyManager]
   [org.postgresql.core BaseConnection]))

(def seed 20261212)

(def windows
  "Window bounds, [lo, hi)."
  {:m1  ["2019-12-01T00:00" "2020-01-01T00:00"]
   :m6  ["2019-07-01T00:00" "2020-01-01T00:00"]
   :m24 ["2018-01-01T00:00" "2020-01-01T00:00"]
   :all ["1991-01-01T00:00" "2020-03-01T00:00"]})

(def crm-omitted
  "Positions the CRM export leaves out (benchmark perturbation)."
  (set (range 1990 2000)))

;; Postgres

(defn connect ^Connection [url] (DriverManager/getConnection url))

(defn execute!
  [url & statements]
  (with-open [conn (connect url)
              stmt (.createStatement conn)]
    (doseq [s statements] (.execute stmt s))))

(defn- bind!
  [^PreparedStatement stmt params]
  (doseq [[i v] (map-indexed vector params)]
    (.setObject stmt (int (inc i)) v)))

(defn- read-value
  [^ResultSet rs i]
  (let [v (.getObject rs (int i))]
    (if (instance? java.sql.Timestamp v)
      (.toLocalDateTime ^java.sql.Timestamp v)
      (if (instance? java.sql.Date v) (.toLocalDate ^java.sql.Date v) v))))

(defn select
  "Rows of a query as vectors."
  [url sql & params]
  (with-open [conn (connect url)
              stmt (.prepareStatement conn sql)]
    (bind! stmt params)
    (with-open [rs (.executeQuery stmt)]
      (let [n (.getColumnCount (.getMetaData rs))]
        (loop [rows (transient [])]
          (if (.next rs)
            (recur (conj! rows (mapv #(read-value rs %) (range 1 (inc n)))))
            (persistent! rows)))))))

(defn insert!
  "Batch-insert rows into a table."
  [url table columns rows]
  (with-open [conn (connect url)]
    (.setAutoCommit conn false)
    (with-open [stmt (.prepareStatement
                       conn
                       (str "INSERT INTO " table " (" (str/join ", " columns)
                            ") VALUES ("
                            (str/join ", " (repeat (count columns) "?"))
                            ")"))]
      (doseq [batch (partition-all 2048 rows)]
        (doseq [row batch] (bind! stmt row) (.addBatch stmt))
        (.executeBatch stmt)))
    (.commit conn)))

(defn ensure-database!
  "Create the database named in `url` when it does not exist."
  [url]
  (let [[_ base db query] (re-find #"^(jdbc:postgresql://[^/]+/)([^?]+)(.*)$"
                                   url)]
    (when (empty? (select (str base "postgres" query)
                          "SELECT 1 FROM pg_database WHERE datname = ?" db))
      (execute! (str base "postgres" query) (str "CREATE DATABASE " db)))))

;; The processor log

(defn split-csv
  "Fields of one CSV line, with RFC 4180 quoting."
  [^String line]
  (let [n   (.length line)
        out (java.util.ArrayList. 16)
        sb  (StringBuilder.)]
    (loop [i      0
           quoted false]
      (if (< i n)
        (let [c (.charAt line i)]
          (cond
            quoted
            (if (= c \")
              (if (and (< (inc i) n) (= \" (.charAt line (inc i))))
                (do (.append sb \") (recur (+ i 2) true))
                (recur (inc i) false))
              (do (.append sb c) (recur (inc i) true)))
            (= c \") (recur (inc i) true)
            (= c \,) (do (.add out (.toString sb))
                         (.setLength sb 0)
                         (recur (inc i) false))
            :else (do (.append sb c) (recur (inc i) false))))
        (do (.add out (.toString sb)) (vec out))))))

(defn- blank->nil [^String s] (when-not (.isEmpty s) s))

(defn- csv-text
  "A CSV field for COPY: nil is NULL, text is always quoted."
  [s]
  (if (nil? s) "" (str \" (str/replace s "\"" "\"\"") \")))

(defn- copy-writer
  "A buffered sink into COPY ... FROM STDIN (FORMAT csv)."
  [^Connection conn sql]
  (let [^CopyIn copy (.copyIn (CopyManager. (.unwrap conn BaseConnection))
                              ^String sql)
        sb           (StringBuilder. (* 2 1024 1024))
        flush!       #(let [bs (.getBytes (.toString sb)
                                          StandardCharsets/UTF_8)]
                        (.writeToCopy copy bs 0 (alength bs))
                        (.setLength sb 0))]
    {:line! (fn [^String line]
              (.append sb line)
              (.append sb \newline)
              (when (> (.length sb) (* 1024 1024)) (flush!)))
     :end!  (fn [] (flush!) (.endCopy copy))}))

(def bank-ddl
  ["DROP SCHEMA IF EXISTS bank CASCADE"
   "CREATE SCHEMA bank"
   (str "CREATE TABLE bank.cards (user_id text NOT NULL,"
        " card_index bigint NOT NULL, card_brand text, card_type text,"
        " expires date, has_chip boolean, cards_issued bigint,"
        " credit_limit numeric(14,2), acct_open_date date,"
        " year_pin_last_changed bigint, card_on_dark_web boolean,"
        " PRIMARY KEY (user_id, card_index))")
   (str "CREATE TABLE bank.transactions (txn_id bigint NOT NULL,"
        " user_id bigint NOT NULL, card_index bigint NOT NULL,"
        " ts timestamp NOT NULL, amount numeric(14,2) NOT NULL,"
        " use_chip text, merchant_name bigint NOT NULL,"
        " merchant_city text, merchant_state text, zip text,"
        " mcc bigint NOT NULL, is_fraud boolean NOT NULL)")
   (str "CREATE TABLE bank.transaction_errors (txn_id bigint NOT NULL,"
        " error text NOT NULL)")])

(def bank-keys
  ["ALTER TABLE bank.transactions ADD PRIMARY KEY (txn_id)"
   "CREATE INDEX transactions_ts ON bank.transactions (ts)"
   "ALTER TABLE bank.transaction_errors ADD PRIMARY KEY (txn_id, error)"
   (str "ALTER TABLE bank.transaction_errors ADD FOREIGN KEY (txn_id)"
        " REFERENCES bank.transactions (txn_id)")
   "ANALYZE bank.transactions"
   "ANALYZE bank.transaction_errors"])

(defn- bump! [^HashMap m k] (.merge m k 1 +))

(defn load-log!
  "COPY the processor log into bank.transactions and bank.transaction_errors
  and return the scan statistics the synthesis needs."
  [url log-path]
  (apply execute! url bank-ddl)
  (let [cards     (HashMap.)
        user-zips (HashMap.)]
    (with-open [txn-conn (connect url)
                err-conn (connect url)
                ^BufferedReader in (io/reader log-path)]
      (let [txns   (copy-writer txn-conn
                                (str "COPY bank.transactions"
                                     " FROM STDIN (FORMAT csv)"))
            errors (copy-writer err-conn
                                (str "COPY bank.transaction_errors"
                                     " FROM STDIN (FORMAT csv)"))]
        (.readLine in)
        (loop [id 0]
          (if-let [line (.readLine in)]
            (let [[user card year month day time amount chip merchant city
                   state zip mcc errs fraud] (split-csv line)
                  date  (format "%s-%02d-%02d" year (Long/parseLong month)
                                (Long/parseLong day))
                  state (blank->nil state)
                  zip   (blank->nil zip)
                  ck    [(Long/parseLong user) (Long/parseLong card)]]
              ((:line! txns)
               (str id "," user "," card "," date " " time ":00,"
                    (subs amount 1) "," (csv-text (blank->nil chip)) ","
                    merchant "," (csv-text (blank->nil city)) ","
                    (csv-text state) "," (csv-text zip) "," mcc ","
                    (if (= fraud "Yes") "t" "f")))
              (doseq [e (distinct (keep #(blank->nil (str/trim %))
                                        (str/split errs #",")))]
                ((:line! errors) (str id "," (csv-text e))))
              (.merge cards ck [date 1]
                      (fn [[d0 n0] [d1 n1]]
                        [(if (neg? (compare d1 d0)) d1 d0) (+ n0 n1)]))
              (when zip
                (bump! user-zips [(first ck) (n/zip5 zip) city state]))
              (recur (inc id)))
            (do ((:end! txns)) ((:end! errors)))))))
    (apply execute! url bank-keys)
    {:cards (into (sorted-map) cards)
     :user-zips (reduce (fn [m [[u z c s] k]] (update m u (fnil conj [])
                                                      [z c s k]))
                        (sorted-map)
                        user-zips)}))

;; Synthesized users and cards (spec section 9, item 2)

(def ^:private first-names
  ["Ada" "Ben" "Cora" "Dev" "Elena" "Farid" "Grace" "Hiro" "Ines" "Jamal"
   "Kira" "Luis" "Mei" "Nadia" "Omar" "Priya" "Quinn" "Rosa" "Sam" "Tara"])

(def ^:private last-names
  ["Abbott" "Baker" "Chen" "Diaz" "Evans" "Fischer" "Garcia" "Hughes"
   "Ito" "Jensen" "Khan" "Lopez" "Moreau" "Novak" "Okafor" "Patel"
   "Quist" "Rossi" "Silva" "Tanaka"])

(defn- pick [^Random r xs] (nth xs (.nextInt r (count xs))))

(defn- weighted
  [^Random r pairs]
  (let [x (.nextDouble r)]
    (loop [[[v w] & more] pairs
           acc            0.0]
      (if (or (empty? more) (< x (+ acc w))) v (recur more (+ acc w))))))

(defn- home
  "The user's most frequent ZIP, then its most frequent (city, state)."
  [entries]
  (when (seq entries)
    (let [by-zip (group-by first entries)
          zip    (first (sort-by (fn [z] [(- (reduce + (map peek (by-zip z))))
                                          z])
                                 (keys by-zip)))
          [_ c s] (first (sort-by (fn [[_ c s k]] [(- k) c s])
                                  (by-zip zip)))]
      [zip c s])))

(defn- round2 [x] (/ (Math/round (* 100.0 (double x))) 100.0))

(defn synthesize
  "Users and cards from the scan, with a fixed seed."
  [{:keys [cards user-zips]} zcta]
  (let [r       (Random. seed)
        geoids  (vec (sort (map #(Long/parseLong %) (keys zcta))))
        by-user (group-by ffirst cards)
        users
        (vec
          (for [u (range 2000)]
            (let [[zip city state] (or (home (user-zips u))
                                       [(format "%05d" (pick r geoids))
                                        nil nil])
                  [g _]  (n/nearest-zcta geoids zip)
                  [la lo] (zcta g)
                  birth  (+ 1935 (.nextInt r 66))]
              {:position u
               :person (str (pick r first-names) " " (pick r last-names))
               :current-age (- 2019 birth)
               :retirement-age (+ 60 (.nextInt r 16))
               :birth-year birth
               :birth-month (inc (.nextInt r 12))
               :gender (if (.nextBoolean r) "Female" "Male")
               :city city
               :state state
               :zipcode (Long/parseLong zip)
               :latitude (round2 la)
               :longitude (round2 lo)
               :per-capita-income-zipcode (+ 15000 (.nextInt r 50000))
               :yearly-income (+ 15000 (.nextInt r 120000))
               :total-debt (.nextInt r 150000)
               :fico-score (+ 480 (.nextInt r 371))
               :num-credit-cards (count (by-user u))})))
        card-rows
        (vec
          (for [[[u i] [first-date _]] cards]
            (let [first-day (LocalDate/parse first-date)
                  opened    (.minusDays first-day (.nextInt r 366))]
              [(format "U%05d" u) i
               (weighted r [["Visa" 0.55] ["Mastercard" 0.3] ["Amex" 0.1]
                            ["Discover" 0.05]])
               (weighted r [["Debit" 0.5] ["Credit" 0.4]
                            ["Debit (Prepaid)" 0.1]])
               (LocalDate/of (+ 2020 (.nextInt r 10)) (inc (.nextInt r 12)) 1)
               (< (.nextDouble r) 0.9)
               (inc (.nextInt r 3))
               (.setScale (bigdec (* 100 (+ 5 (.nextInt r 296)))) 2)
               opened
               (+ (.getYear opened)
                  (.nextInt r (max 1 (- 2021 (.getYear opened)))))
               false])))]
    {:users users :cards card-rows}))

;; Exports

(def crm-fields
  [:person :current-age :retirement-age :birth-year :birth-month :gender
   :city :state :zipcode :latitude :longitude :per-capita-income-zipcode
   :yearly-income :total-debt :fico-score :num-credit-cards])

(defn- csv-field
  [v]
  (cond (nil? v)    ""
        (string? v) (csv-text v)
        :else       (str v)))

(defn write-export!
  "Write records as EDN Lines and as CSV with the given fields."
  [dir base fields records]
  (with-open [^Writer w (io/writer (io/file dir (str base ".ednl")))]
    (doseq [rec records]
      (.write w (pr-str (into {} (remove (comp nil? val))
                              (select-keys rec fields))))
      (.write w "\n")))
  (with-open [^Writer w (io/writer (io/file dir (str base ".csv")))]
    (.write w (str (str/join "," (map name fields)) "\n"))
    (doseq [rec records]
      (.write w (str (str/join "," (map #(csv-field (get rec %)) fields))
                     "\n")))))

(defn read-mcc
  [path]
  (with-open [^BufferedReader in (io/reader path)]
    (.readLine in)
    (vec (for [line  (line-seq in)
               :let  [[mcc desc _ _ _ irs] (split-csv line)]
               :when (seq mcc)]
           {:mcc mcc :description desc :irs-reportable irs}))))

(defn read-zcta
  "geoid -> [lat lon] from the Gazetteer file."
  [path]
  (with-open [^BufferedReader in (io/reader path)]
    (.readLine in)
    (into (sorted-map)
          (for [line (line-seq in)
                :let [cols (str/split (str/trim line) #"\t")]]
            [(first cols) [(parse-double (str/trim (nth cols 5)))
                           (parse-double (str/trim (nth cols 6)))]]))))

(def oracle-ddl
  ["DROP SCHEMA IF EXISTS oracle CASCADE"
   "CREATE SCHEMA oracle"
   (str "CREATE TABLE oracle.crm_customers (position bigint PRIMARY KEY,"
        " person text, current_age bigint, retirement_age bigint,"
        " birth_year bigint, birth_month bigint, gender text, city text,"
        " state text, zipcode bigint, latitude double precision,"
        " longitude double precision, per_capita_income_zipcode bigint,"
        " yearly_income bigint, total_debt bigint, fico_score bigint,"
        " num_credit_cards bigint)")
   (str "CREATE TABLE oracle.mcc_codes (mcc text PRIMARY KEY,"
        " description text, irs_reportable text)")
   (str "CREATE TABLE oracle.census_zcta (geoid text PRIMARY KEY,"
        " lat double precision, lon double precision)")])

(defn- snake [k] (str/replace (name k) "-" "_"))

(defn write-sources!
  "Synthesize users and cards, load the registry, write the exports and the
  oracle's copies of them."
  [url data-dir export-dir scan]
  (let [zcta  (read-zcta (io/file data-dir "2023_Gaz_zcta_national.txt"))
        mcc   (read-mcc (io/file data-dir "mcc_codes.csv"))
        {:keys [users cards]} (synthesize scan zcta)
        crm   (remove (comp crm-omitted :position) users)]
    (.mkdirs (io/file export-dir))
    (execute! url "TRUNCATE bank.cards")
    (insert! url "bank.cards"
             ["user_id" "card_index" "card_brand" "card_type" "expires"
              "has_chip" "cards_issued" "credit_limit" "acct_open_date"
              "year_pin_last_changed" "card_on_dark_web"]
             cards)
    (execute! url "ANALYZE bank.cards")
    (write-export! export-dir "crm_customers" crm-fields crm)
    (write-export! export-dir "mcc_codes" [:mcc :description :irs-reportable]
                   mcc)
    (write-export! export-dir "census_zcta" [:geoid :lat :lon]
                   (for [[g [la lo]] zcta] {:geoid g :lat la :lon lo}))
    (apply execute! url oracle-ddl)
    (insert! url "oracle.crm_customers"
             (map snake (into [:position] crm-fields))
             (map (apply juxt :position crm-fields) crm))
    (insert! url "oracle.mcc_codes" ["mcc" "description" "irs_reportable"]
             (map (juxt :mcc :description :irs-reportable) mcc))
    (insert! url "oracle.census_zcta" ["geoid" "lat" "lon"]
             (for [[g [la lo]] zcta] [g la lo]))
    (execute! url "ANALYZE oracle.crm_customers")
    {:users (count users) :crm (count crm) :cards (count cards)
     :mcc (count mcc) :zcta (count zcta)}))

;; Windows and native dimensions

(defn window-manifest
  "Bounds and point transaction of each window."
  [url ids]
  (into (sorted-map)
        (for [w ids]
          (let [[lo hi] (map #(LocalDateTime/parse %) (windows w))
                mid     (.plusSeconds lo (quot (.getSeconds
                                                 (java.time.Duration/between
                                                   lo hi))
                                               2))
                [[id user]]
                (select url
                        (str "SELECT txn_id, user_id FROM bank.transactions"
                             " WHERE ts >= ? AND btrim(merchant_city)"
                             " <> 'ONLINE' ORDER BY ts, txn_id LIMIT 1")
                        mid)
                [[rows]]
                (select url
                        (str "SELECT count(*) FROM bank.transactions"
                             " WHERE ts >= ? AND ts < ?")
                        lo hi)]
            [w {:lo (str lo) :hi (str hi) :id id :user user :rows rows}]))))

(def native-schema
  {:spelling/key       {:db/valueType :db.type/string
                        :db/unique :db.unique/identity}
   :spelling/source    {:db/valueType :db.type/keyword}
   :spelling/city      {:db/valueType :db.type/string}
   :spelling/state     {:db/valueType :db.type/string}
   :spelling/place     {:db/valueType :db.type/ref}
   :spelling/method    {:db/valueType :db.type/keyword}
   :place/key          {:db/valueType :db.type/string
                        :db/unique :db.unique/identity}
   :place/granularity  {:db/valueType :db.type/keyword}
   :place/zip          {:db/valueType :db.type/string}
   :place/city         {:db/valueType :db.type/string
                        :db/cardinality :db.cardinality/many}
   :place/state        {:db/valueType :db.type/string}
   :place/country      {:db/valueType :db.type/string}
   :place/lat          {:db/valueType :db.type/double}
   :place/lon          {:db/valueType :db.type/double}
   :place/geo-method   {:db/valueType :db.type/keyword}
   :code/key           {:db/valueType :db.type/string
                        :db/unique :db.unique/identity}
   :code/system        {:db/valueType :db.type/keyword}
   :code/raw           {:db/valueType :db.type/string}
   :code/long          {:db/valueType :db.type/long}
   :mcc/code           {:db/valueType :db.type/long
                        :db/unique :db.unique/identity}
   :mcc/description    {:db/valueType :db.type/string}
   :mcc/irs-reportable {:db/valueType :db.type/boolean}
   :mcc/irs-raw        {:db/valueType :db.type/string}
   :merchant/name      {:db/valueType :db.type/long
                        :db/unique :db.unique/identity}
   :merchant/category  {:db/valueType :db.type/ref
                        :db/cardinality :db.cardinality/many}})

(defn- by-count
  "The key with the largest count, ties to the smaller key."
  [counts]
  (key (first (sort-by (fn [[k c]] [(- c) k]) counts))))

(defn dimensions
  "Spellings, places, codes, MCCs and merchants of one window."
  [url zcta mcc-list crm [lo hi]]
  (let [geoids    (vec (sort (map #(Long/parseLong %) (keys zcta))))
        processor (select url
                          (str "SELECT merchant_city, merchant_state, zip,"
                               " count(*) FROM bank.transactions"
                               " WHERE ts >= ? AND ts < ? GROUP BY 1, 2, 3")
                          lo hi)
        countries (n/country-spellings
                    (reduce (fn [m [city st zip k]]
                              (if (and (not (n/online? city))
                                       (n/present? st)
                                       (nil? (n/us-state st zip)))
                                (update m st (fnil + 0) k)
                                m))
                            {}
                            processor))
        p-spell   (for [[city st zip k] processor]
                    (let [p (n/place city st zip countries)]
                      {:source :processor :city city :state st :zip zip
                       :count k :place p}))
        c-spell   (for [[[city st z] k] (frequencies
                                          (map (juxt :city :state :zipcode)
                                               crm))]
                    {:source :crm :city city :state st :zip z :count k
                     :place {:method :crm-zip5 :key (str "US-" (n/zip5 z))
                             :granularity :zip :zip (n/zip5 z)
                             :state (n/us-state st z)
                             :country "United States"
                             :city (n/fold-city city)}})
        spellings (concat p-spell c-spell)
        places
        (vec
          (for [[k ss] (group-by (comp :key :place) (filter (comp :key :place)
                                                           spellings))]
            (let [p      (:place (first ss))
                  states (reduce (fn [m s]
                                   (if-let [st (:state (:place s))]
                                     (update m st (fnil + 0) (:count s))
                                     m))
                                 {}
                                 ss)
                  [g gm] (when (= :zip (:granularity p))
                           (n/nearest-zcta geoids (:zip p)))]
              (cond-> {:key k
                       :granularity (:granularity p)
                       :cities (into (sorted-set) (keep (comp :city :place))
                                     ss)
                       :country (:country p)
                       :geo-method (or gm :none)}
                (:zip p)     (assoc :zip (:zip p))
                (seq states) (assoc :state (by-count states))
                g            (assoc :lat (first (zcta g))
                                    :lon (second (zcta g)))))))
        codes     (for [[raw] (select url
                                      (str "SELECT DISTINCT user_id"
                                           " FROM bank.cards"))]
                    {:raw raw :long (Long/parseLong (subs raw 1))})
        mcc-desc  (into {} (map (juxt #(Long/parseLong (:mcc %)) identity))
                        mcc-list)
        pairs     (select url
                          (str "SELECT DISTINCT merchant_name, mcc"
                               " FROM bank.transactions"
                               " WHERE ts >= ? AND ts < ?")
                          lo hi)
        mccs      (for [code (sort (distinct (map second pairs)))]
                    (let [m (mcc-desc code)]
                      (cond-> {:code code}
                        m (assoc :description (:description m)
                                 :irs-reportable (= "Yes" (:irs-reportable m))
                                 :irs-raw (:irs-reportable m)))))]
    {:spellings (vec spellings)
     :places places
     :codes (vec codes)
     :mccs (vec mccs)
     :merchants (into (sorted-map)
                      (map (fn [[m ps]]
                             [m (into (sorted-set) (map second) ps)]))
                      (group-by first pairs))}))

(defn spelling-key
  [{:keys [source city state zip]}]
  (pr-str [source city state zip]))

(defn write-native!
  "Transact the dimensions into a fresh Datalevin database at `path`."
  [path {:keys [spellings places codes mccs merchants]}]
  (let [conn (d/get-conn path native-schema)]
    (try
      (doseq [batch (partition-all 10000 places)]
        (d/transact! conn
                     (vec (for [p batch]
                            (into {:place/key (:key p)
                                   :place/granularity (:granularity p)
                                   :place/country (:country p)
                                   :place/geo-method (:geo-method p)}
                                  (remove (comp nil? val))
                                  {:place/zip (:zip p)
                                   :place/city (not-empty (vec (:cities p)))
                                   :place/state (:state p)
                                   :place/lat (:lat p)
                                   :place/lon (:lon p)})))))
      (doseq [batch (partition-all 10000 spellings)]
        (d/transact! conn
                     (vec (for [s batch]
                            (into {:spelling/key (spelling-key s)
                                   :spelling/source (:source s)
                                   :spelling/method (:method (:place s))}
                                  (remove (comp nil? val))
                                  {:spelling/city (:city s)
                                   :spelling/state (:state s)
                                   :spelling/zip (:zip s)
                                   :spelling/place
                                   (some->> (:key (:place s))
                                            (vector :place/key))})))))
      (d/transact! conn
                   (vec (for [c codes]
                          {:code/key (str "registry-user|" (:raw c))
                           :code/system :registry-user
                           :code/raw (:raw c)
                           :code/long (:long c)})))
      (d/transact! conn
                   (vec (for [m mccs]
                          (into {:mcc/code (:code m)}
                                (remove (comp nil? val))
                                {:mcc/description (:description m)
                                 :mcc/irs-reportable (:irs-reportable m)
                                 :mcc/irs-raw (:irs-raw m)}))))
      (doseq [batch (partition-all 10000 merchants)]
        (d/transact! conn
                     (vec (for [[m codes] batch]
                            {:merchant/name m
                             :merchant/category
                             (mapv #(vector :mcc/code %) codes)}))))
      (finally (d/close conn)))))

(defn write-oracle-dimensions!
  "Load the dimensions into schema `dims_<window>` of the oracle."
  [url window {:keys [spellings places codes mccs merchants]}]
  (let [s (str "dims_" (name window))]
    (execute! url
              (str "DROP SCHEMA IF EXISTS " s " CASCADE")
              (str "CREATE SCHEMA " s)
              (str "CREATE TABLE " s ".spellings (key text PRIMARY KEY,"
                   " source text, city text, state text, zip text,"
                   " place_key text, method text)")
              (str "CREATE TABLE " s ".places (key text PRIMARY KEY,"
                   " granularity text, zip text, state text, country text,"
                   " lat double precision, lon double precision,"
                   " geo_method text)")
              (str "CREATE TABLE " s ".place_cities (place_key text,"
                   " city text, PRIMARY KEY (place_key, city))")
              (str "CREATE TABLE " s ".codes (key text PRIMARY KEY,"
                   " system text, raw text, long bigint)")
              (str "CREATE TABLE " s ".mccs (code bigint PRIMARY KEY,"
                   " description text, irs_reportable boolean, irs_raw text)")
              (str "CREATE TABLE " s ".merchant_categories (name bigint,"
                   " mcc bigint, PRIMARY KEY (name, mcc))"))
    (insert! url (str s ".spellings")
             ["key" "source" "city" "state" "zip" "place_key" "method"]
             (for [x spellings]
               [(spelling-key x) (name (:source x)) (:city x) (:state x)
                (some-> (:zip x) str) (:key (:place x))
                (name (:method (:place x)))]))
    (insert! url (str s ".places")
             ["key" "granularity" "zip" "state" "country" "lat" "lon"
              "geo_method"]
             (for [p places]
               [(:key p) (name (:granularity p)) (:zip p) (:state p)
                (:country p) (:lat p) (:lon p) (name (:geo-method p))]))
    (insert! url (str s ".place_cities") ["place_key" "city"]
             (for [p places c (:cities p)] [(:key p) c]))
    (insert! url (str s ".codes") ["key" "system" "raw" "long"]
             (for [c codes]
               [(str "registry-user|" (:raw c)) "registry-user" (:raw c)
                (:long c)]))
    (insert! url (str s ".mccs")
             ["code" "description" "irs_reportable" "irs_raw"]
             (map (juxt :code :description :irs-reportable :irs-raw) mccs))
    (insert! url (str s ".merchant_categories") ["name" "mcc"]
             (for [[m codes] merchants c codes] [m c]))
    (execute! url
              (str "ANALYZE " s ".spellings")
              (str "ANALYZE " s ".places"))))

(defn derive-window!
  [url data-dir export-dir native-dir window]
  (let [zcta (read-zcta (io/file data-dir "2023_Gaz_zcta_national.txt"))
        mcc  (read-mcc (io/file data-dir "mcc_codes.csv"))
        crm  (with-open [^BufferedReader in
                         (io/reader (io/file export-dir "crm_customers.ednl"))]
               (mapv edn/read-string (line-seq in)))
        dims (dimensions url zcta mcc crm
                         (map #(LocalDateTime/parse %) (windows window)))
        path (str (io/file native-dir (name window)))]
    (when (.exists (io/file path))
      (doseq [f (reverse (file-seq (io/file path)))] (io/delete-file f)))
    (write-native! path dims)
    (write-oracle-dimensions! url window dims)
    (into {} (map (fn [[k v]] [k (count v)])) dims)))
