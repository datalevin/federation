(ns ^:no-doc datalevin.federation.pattern
  "Match one source fact against a pattern clause's terms."
  (:import
   [datalevin.utl QueryKey]))

(set! *warn-on-reflection* true)

(defn match
  "Extend bindings with the variables of terms that fact binds, or return nil
  when the fact does not match. Constants use predicate equivalence. A
  variable supplied in bindings (a planning constant or a dependent input)
  uses exact query-key equality; a repeated variable within the clause uses
  equivalence."
  [bindings terms fact]
  (reduce (fn [bound [[tag x] v]]
            (when bound
              (case tag
                :ignore bound
                :const (when (QueryKey/equiv x v) bound)
                :var (if (contains? bound x)
                       (when (if (contains? bindings x)
                               (QueryKey/equals (get bound x) v)
                               (QueryKey/equiv (get bound x) v))
                         bound)
                       (assoc bound x v)))))
          bindings
          (map vector terms fact)))
