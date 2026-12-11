(ns ^:no-doc datalevin.federation.tmd.mapping
  "Accepted logical definitions for application-owned datasets."
  (:require
   [datalevin.federation.entity-ref :as ref]
   [datalevin.federation.mapping :as mapping]
   [datalevin.query.source.value :as value]))

(defn fail!
  [error phase]
  (throw (ex-info "Dataset query source failed" {:error error :phase phase})))

(defn ensure!
  [condition phase]
  (when-not condition (fail! :query-source/invalid phase)))

(defn- column?
  [types spec]
  (and (map? spec)
       (= #{:column :type} (set (keys spec)))
       (or (string? (:column spec)) (keyword? (:column spec)))
       (types (:type spec))))

(defn accept-mapping
  "Accept a declared dataset key and scalar attribute mappings without data I/O.
  Each entry in :key and each value in :attributes is {:column name :type
  type}."
  [{:keys [source-instance-id relation-id identity-attribute key attributes]
    :as declaration}]
  (ensure! (and (map? declaration)
                (= #{:source-instance-id :relation-id :identity-attribute :key
                     :attributes}
                   (set (keys declaration)))
                (uuid? source-instance-id)
                (keyword? relation-id)
                (keyword? identity-attribute)
                (vector? key)
                (seq key)
                (every? #(column? (disj value/scalar-types :data) %) key)
                (apply distinct? (map :column key))
                (map? attributes)
                (every? keyword? (keys attributes))
                (not (contains? attributes identity-attribute))
                (every? #(column? value/scalar-types %) (vals attributes)))
           :mapping)
  (let [key-columns (mapv :column key)
        domain [source-instance-id :tmd/dataset relation-id key-columns]
        accepted
        {:representation-version 2
         :relation-id relation-id
         :source-instance-id source-instance-id
         :identity
         {:type (mapping/entity-type ref/type-contract domain (mapv :type key))
          :attribute identity-attribute
          :scope :durable
          :extraction {:shape :key-tuple
                       :expressions (mapv #(vector :column %) key-columns)}}

         :attributes (into {}
                           (map (fn [[attribute {:keys [column type]}]]
                                  [attribute
                                   {:extraction {:shape :value
                                                 :expression [:column column]}
                                    :type type
                                    :cardinality :one
                                    :null :absent
                                    :conversion {:version 1}}]))
                           attributes)
         :scope {:id (pr-str relation-id) :kind :full :parameters {}}
         :completion {:domain :finite :extent :all-matches}
         :requirements {:key key :columns (into (set key) (vals attributes))}
         :dependencies {:provider {:name :tech.ml.dataset :version 1}
                        :conversion-version 1}}]
    (mapping/compile-logical-mapping accepted)
    accepted))

(defn compiled!
  [accepted]
  (let [compiled  (mapping/compile-logical-mapping accepted)
        canonical (accept-mapping
                    {:source-instance-id (:source-instance-id accepted)
                     :relation-id (:relation-id accepted)
                     :identity-attribute (get-in accepted
                                                 [:identity :attribute])
                     :key (get-in accepted [:requirements :key])
                     :attributes (into {}
                                       (map (fn [[a body]]
                                              [a
                                               {:column (get-in body
                                                                [:extraction
                                                                 :expression 1])
                                                :type (:type body)}]))
                                       (:attributes accepted))})]
    (ensure! (= canonical
                (update accepted :dependencies dissoc :definition-contracts))
             :mapping)
    compiled))
