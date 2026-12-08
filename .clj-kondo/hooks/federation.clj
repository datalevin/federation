(ns hooks.federation
  (:require [clj-kondo.hooks-api :as api]))

(defn extend-freeze [{:keys [node]}]
  (let [[_ type tag bindings & body] (:children node)]
    {:node (api/list-node
             [(api/token-node 'do) type tag
              (api/list-node (list* (api/token-node 'fn) bindings body))])}))

(defn extend-thaw [{:keys [node]}]
  (let [[_ tag bindings & body] (:children node)]
    {:node (api/list-node
             [(api/token-node 'do) tag
              (api/list-node (list* (api/token-node 'fn) bindings body))])}))
