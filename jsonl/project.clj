(defproject org.clojars.huahaiy/datalevin-federation-jsonl "1.2.11"
  :description "Verified JSON Lines snapshots for Datalevin federation"
  :url "https://github.com/datalevin/federation"
  :license {:name "EPL-2.0" :url "https://www.eclipse.org/legal/epl-2.0/"}
  :dependencies [[org.clojure/clojure "1.12.6"]
                 [com.fasterxml.jackson.core/jackson-core "2.21.2"]
                 [org.clojars.huahaiy/datalevin-federation-file "1.2.11"]
                 [datalevin "1.2.11" :scope "provided"]]
  :filespecs [{:type :path :path "../LICENSE"}]
  :deploy-repositories [["clojars"
                         {:url "https://repo.clojars.org"
                          :username :env/clojars_username
                          :password :env/clojars_password
                          :sign-releases false}]])
