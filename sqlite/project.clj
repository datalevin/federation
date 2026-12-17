(defproject org.clojars.huahaiy/datalevin-federation-sqlite "1.2.13"
  :description "Read-only SQLite table access for Datalevin federation"
  :url "https://github.com/datalevin/federation"
  :license {:name "EPL-2.0" :url "https://www.eclipse.org/legal/epl-2.0/"}
  :dependencies [[org.clojure/clojure "1.12.6"]
                 [org.xerial/sqlite-jdbc "3.54.1.0"]
                 [org.clojars.huahaiy/datalevin-federation-sql "1.2.13"]
                 [datalevin "1.2.13" :scope "provided"]]
  :filespecs [{:type :path :path "../LICENSE"}]
  :deploy-repositories [["clojars"
                         {:url "https://repo.clojars.org"
                          :username :env/clojars_username
                          :password :env/clojars_password
                          :sign-releases false}]])
