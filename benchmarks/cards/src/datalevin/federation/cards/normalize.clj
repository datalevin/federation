(ns datalevin.federation.cards.normalize
  "Place normalization of the Cards benchmark (spec section 3.4)."
  (:require
   [clojure.string :as str]))

(defn fold-ws
  "Trim and collapse whitespace; nil stays nil."
  [s]
  (when s (str/replace (str/trim s) #"\s+" " ")))

(def ^:private usps-words
  {"st" "saint" "ft" "fort" "mt" "mount" "mtn" "mountain" "pt" "point"
   "n"  "north" "s" "south" "e" "east" "w" "west"
   "ne" "northeast" "nw" "northwest" "se" "southeast" "sw" "southwest"})

(defn fold-city
  "Lower-case fold-ws, strip a trailing period per word and expand USPS
  Publication 28 abbreviations."
  [s]
  (when s
    (->> (str/split (str/lower-case (fold-ws s)) #" ")
         (map #(let [w (str/replace % #"\.$" "")] (get usps-words w w)))
         (str/join " "))))

(defn zip5
  "Strip a -dddd suffix, take the leading digits and zero-pad to five. Accepts
  the processor's float text (\"91750.0\") and the CRM's integers."
  [z]
  (when (some? z)
    (let [s      (str/replace (str/trim (str z)) #"-\d{4}$" "")
          digits (re-find #"^\d+" s)]
      (when (and digits (<= (count digits) 5))
        (format "%05d" (Long/parseLong digits))))))

(def usps-names
  "USPS codes of the states, DC and the territories, by full name."
  {"alabama" "AL" "alaska" "AK" "arizona" "AZ" "arkansas" "AR"
   "california" "CA" "colorado" "CO" "connecticut" "CT" "delaware" "DE"
   "district of columbia" "DC" "florida" "FL" "georgia" "GA" "hawaii" "HI"
   "idaho" "ID" "illinois" "IL" "indiana" "IN" "iowa" "IA" "kansas" "KS"
   "kentucky" "KY" "louisiana" "LA" "maine" "ME" "maryland" "MD"
   "massachusetts" "MA" "michigan" "MI" "minnesota" "MN" "mississippi" "MS"
   "missouri" "MO" "montana" "MT" "nebraska" "NE" "nevada" "NV"
   "new hampshire" "NH" "new jersey" "NJ" "new mexico" "NM" "new york" "NY"
   "north carolina" "NC" "north dakota" "ND" "ohio" "OH" "oklahoma" "OK"
   "oregon" "OR" "pennsylvania" "PA" "rhode island" "RI"
   "south carolina" "SC" "south dakota" "SD" "tennessee" "TN" "texas" "TX"
   "utah" "UT" "vermont" "VT" "virginia" "VA" "washington" "WA"
   "west virginia" "WV" "wisconsin" "WI" "wyoming" "WY"
   "american samoa" "AS" "guam" "GU" "northern mariana islands" "MP"
   "puerto rico" "PR" "u.s. virgin islands" "VI" "virgin islands" "VI"
   "federated states of micronesia" "FM" "marshall islands" "MH"
   "palau" "PW"})

(def ^:private usps-codes
  (into #{"AA" "AE" "AP"} (vals usps-names)))

(defn us-state
  "The USPS code for a raw state, or nil. Full names count only with a ZIP."
  [st zip]
  (let [s (fold-ws st)]
    (cond
      (nil? s)                                  nil
      (contains? usps-codes (str/upper-case s)) (str/upper-case s)
      (some? zip)                               (usps-names
                                                  (str/lower-case s)))))

(defn online? [city] (= "ONLINE" (fold-ws city)))

(defn present? [s] (some? (fold-ws s)))

(defn country-spellings
  "Map lower(fold-ws(state)) to its country spelling: the most frequent raw
  spelling by window count, ties to the smaller string. `counts` maps raw
  state spellings of abroad rows to their window counts."
  [counts]
  (into {}
        (map (fn [[folded spellings]]
               [folded
                (first (first (sort-by (fn [[raw n]] [(- n) raw])
                                       spellings)))]))
        (group-by #(str/lower-case (fold-ws (key %))) counts)))

(defn place
  "Place of a processor spelling: {:method m :key k ...} or {:method m}."
  [city st zip countries]
  (let [code (us-state st zip)]
    (cond
      (online? city)
      {:method :online}

      (and code (some? zip) (zip5 zip))
      {:method :us-zip5 :key (str "US-" (zip5 zip)) :granularity :zip
       :zip (zip5 zip) :state code :country "United States"
       :city (fold-city city)}

      code
      {:method :us-city :key (str "US-" code "|" (fold-city city))
       :granularity :city :state code :country "United States"
       :city (fold-city city)}

      (present? st)
      (let [country (countries (str/lower-case (fold-ws st)))]
        {:method :abroad-city :key (str country "|" (fold-city city))
         :granularity :city :country country :city (fold-city city)})

      :else
      {:method :no-place})))

(defn nearest-zcta
  "The ZCTA geoid for a zip5: itself when present, else the numerically
  nearest, ties to the lower. `geoids` is a sorted vector of longs."
  [geoids zip]
  (let [z (Long/parseLong zip)
        i (java.util.Collections/binarySearch geoids z)]
    (if (>= i 0)
      [(format "%05d" z) :zcta]
      (let [i  (- (inc i))
            lo (when (pos? i) (geoids (dec i)))
            hi (when (< i (count geoids)) (geoids i))
            g  (cond (nil? lo) hi
                     (nil? hi) lo
                     (<= (- z lo) (- hi z)) lo
                     :else hi)]
        [(format "%05d" g) :nearest-zcta]))))
