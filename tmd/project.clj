(defproject org.clojars.huahaiy/datalevin-federation-tmd "1.2.11"
  :description "Columnar tech.ml.dataset snapshots for Datalevin federation"
  :url "https://github.com/datalevin/federation"
  :license {:name "EPL-2.0" :url "https://www.eclipse.org/legal/epl-2.0/"}
  :dependencies [[org.clojure/clojure "1.12.6"]
                 [techascent/tech.ml.dataset "8.027"]
                 [org.clojars.huahaiy/datalevin-federation-core "1.2.11"]
                 [datalevin "1.2.11" :scope "provided"]]
  :filespecs [{:type :path :path "../LICENSE"}])
