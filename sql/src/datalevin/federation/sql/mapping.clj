(ns ^:no-doc datalevin.federation.sql.mapping
  "Accepted metadata for SQL base tables with provider-enforced keys."
  (:require
   [datalevin.federation.sql.jdbc :as jdbc :refer [ensure!]]
   [datalevin.federation.entity-ref :as ref]
   [datalevin.federation.mapping :as mapping]))

(defn accept-mapping
  "Accept a discovered table with a primary key and scalar column mappings.
  The declaration supplies :source-instance-id, :relation-id,
  :identity-attribute, and :attributes (attribute keyword -> column name)."
  [{:keys [provider domain-tag key-types logical-type catalog-keys]}
   {:keys [table columns primary-key] :as catalog}
   {:keys [source-instance-id relation-id identity-attribute attributes]
    :as declaration}]
  (jdbc/table! table)
  (ensure! (and (= #{:source-instance-id :relation-id :identity-attribute
                     :attributes}
                   (set (keys declaration)))
                (uuid? source-instance-id)
                (keyword? relation-id)
                (keyword? identity-attribute)
                (map? attributes)
                (every? keyword? (keys attributes))
                (not (contains? attributes identity-attribute))
                (vector? primary-key)
                (seq primary-key)
                (apply distinct? primary-key)
                (every? (fn [column]
                          (let [entry (get columns column)]
                            (and (jdbc/identifier? column)
                                 (false? (:nullable? entry))
                                 (key-types (logical-type (:sql-type entry))))))
                        primary-key))
           :mapping)
  (let [used     (into (set primary-key) (vals attributes))
        physical (select-keys columns used)
        types    (into {}
                       (map (fn [[name column]] [name
                                                 (logical-type (:sql-type
                                                                 column))]))
                       physical)
        attrs    (into {}
                       (map (fn [[attribute column]]
                              [attribute
                               {:extraction {:shape :value
                                             :expression [:column column]}
                                :type (get types column)
                                :cardinality :one
                                :null :absent
                                :conversion {:version 1}}]))
                       attributes)
        domain   [source-instance-id domain-tag table primary-key]
        accepted {:representation-version 2
                  :relation-id relation-id
                  :source-instance-id source-instance-id
                  :identity {:type (mapping/entity-type ref/type-contract
                                                        domain
                                                        (mapv types
                                                              primary-key))
                             :attribute identity-attribute
                             :scope :durable
                             :extraction {:shape :key-tuple
                                          :expressions (mapv #(vector :column %)
                                                             primary-key)}}
                  :attributes attrs
                  :scope {:id (pr-str table) :kind :full :parameters {}}
                  :completion {:domain :finite :extent :all-matches}
                  :requirements (assoc (select-keys catalog catalog-keys)
                                       :table table
                                       :primary-key primary-key
                                       :columns physical)
                  :dependencies {:provider {:name provider :version 1}
                                 :conversion-version 1}}]
    (ensure! (every? (fn [column]
                       (and (jdbc/identifier? column)
                            (some? (types column))
                            (boolean? (get-in physical [column :nullable?]))))
                     used)
             :mapping)
    (mapping/compile-logical-mapping accepted)
    accepted))

(defn compiled!
  [engine accepted]
  (let [compiled  (mapping/compile-logical-mapping accepted)
        canonical (accept-mapping
                    engine
                    (:requirements accepted)
                    {:source-instance-id (:source-instance-id accepted)
                     :relation-id (:relation-id accepted)
                     :identity-attribute (get-in accepted
                                                 [:identity :attribute])
                     :attributes
                     (into {}
                           (map
                             (fn [[a body]]
                               [a (get-in body [:extraction :expression 1])]))
                           (:attributes accepted))})]
    (ensure! (= canonical
                (update accepted :dependencies dissoc :definition-contracts))
             :mapping)
    compiled))
