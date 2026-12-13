(ns datalevin.federation.cards.sources
  "Federation sources of the Cards benchmark."
  (:require
   [clojure.java.io :as io]
   [datalevin.federation.file :as export]
   [datalevin.federation.postgres :as pg]))

(def bank-source-id #uuid "6f1d1c52-0b7e-4c63-9d0e-2b4a91c0ca01")
(def crm-source-id #uuid "6f1d1c52-0b7e-4c63-9d0e-2b4a91c0ca02")
(def mcc-source-id #uuid "6f1d1c52-0b7e-4c63-9d0e-2b4a91c0ca03")

(def transactions
  {:table "transactions"
   :identity :txn/id
   :attributes {:txn/user "user_id"
                :txn/card-index "card_index"
                :txn/time "ts"
                :txn/amount "amount"
                :txn/use-chip "use_chip"
                :txn/merchant-name "merchant_name"
                :txn/merchant-city "merchant_city"
                :txn/merchant-state "merchant_state"
                :txn/zip "zip"
                :txn/mcc "mcc"
                :txn/fraud? "is_fraud"}})

(def cards
  {:table "cards"
   :identity :card/id
   :attributes {:card/user "user_id"
                :card/index "card_index"
                :card/brand "card_brand"
                :card/type "card_type"
                :card/expires "expires"
                :card/has-chip? "has_chip"
                :card/credit-limit "credit_limit"
                :card/acct-open-date "acct_open_date"}})

(defn- accept
  [profile {:keys [table identity attributes]}]
  (pg/accept-mapping (pg/discover profile ["bank" table])
                     {:source-instance-id bank-source-id
                      :relation-id (keyword "cards" table)
                      :identity-attribute identity
                      :attributes attributes}))

(defn bank
  "{:txn :cards :err} sources over one Postgres profile."
  [url]
  (let [profile {:jdbc-url url :compute-context-id :cards/bank}
        txn     (accept profile transactions)
        txn-ty  (get-in txn [:identity :type])
        errors  (accept profile
                        {:table "transaction_errors"
                         :identity :txn-error/id
                         :attributes
                         {:txn-error/txn
                          {:column "txn_id"
                           :reference
                           {:type txn-ty
                            :domain (get-in txn-ty
                                            [:parameters
                                             :identity-domain-id])}}
                          :txn-error/name "error"}})]
    {:txn (pg/source txn profile)
     :cards (pg/source (accept profile cards) profile)
     :err (pg/source errors profile)}))

(defn- field
  [k type]
  {:extraction {:shape :value
                :expression (if (vector? k) k [:field k])}
   :type type :cardinality :one :null :absent :conversion {:version 1}})

(def crm-attributes
  ;; The export has no id: a person is their 0-based position in the file.
  {:crm/position [[:record-ordinal 0] :long]
   :crm/person [:person :string]
   :crm/current-age [:current-age :long]
   :crm/birth-year [:birth-year :long]
   :crm/gender [:gender :string]
   :crm/city [:city :string]
   :crm/state [:state :string]
   :crm/zipcode [:zipcode :long]
   :crm/latitude [:latitude :double]
   :crm/longitude [:longitude :double]
   :crm/yearly-income [:yearly-income :long]
   :crm/total-debt [:total-debt :long]
   :crm/fico-score [:fico-score :long]
   :crm/num-credit-cards [:num-credit-cards :long]})

(def mcc-attributes
  {:mcc/mcc [:mcc :string]
   :mcc/description [:description :string]
   :mcc/irs-reportable [:irs-reportable :string]})

(defn file-source
  [path source-id relation domain attributes]
  (let [path     (str path)
        accepted (export/accept-mapping
                   {:relation-id relation
                    :source-instance-id source-id
                    :domain domain
                    :identity-epoch 0
                    :identity-attribute (keyword (name domain) "row")
                    :scope {:id (str (name domain) ":all") :kind :full
                            :parameters {}}
                    :attributes (into {}
                                      (map (fn [[a [k t]]] [a (field k t)]))
                                      attributes)}
                   (export/manifest path (random-uuid)))]
    (export/source accepted {:path path
                             :compute-context-id relation
                             :statistics? true})))

(defn exports
  "{:crm :mcc} sources over the exports directory."
  [dir]
  {:crm (file-source (io/file dir "crm_customers.ednl") crm-source-id
                     :cards/crm :crm crm-attributes)
   :mcc (file-source (io/file dir "mcc_codes.ednl") mcc-source-id
                     :cards/mcc :mcc mcc-attributes)})
