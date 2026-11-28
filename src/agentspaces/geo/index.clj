;; Copyright 2026 Bad Monkey, Inc.
;;
;; Licensed under the Apache License, Version 2.0 (the "License");
;; you may not use this file except in compliance with the License.
;; You may obtain a copy of the License at
;;
;;      https://www.apache.org/licenses/LICENSE-2.0
;;
;; Unless required by applicable law or agreed to in writing, software
;; distributed under the License is distributed on an "AS IS" BASIS,
;; WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
;; See the License for the specific language governing permissions and
;; limitations under the License.

(ns agentspaces.geo.index
  "The feature index over a DataScript database (srad/agentspaces-geo.md GEO-X-01 to X-03), with no peer: a GeoFeature
  is an entity keyed by its id, with its kind, label, `at`, bounds, a folded search text and its GeoJSON; a point's
  past positions are entities of their own, kept for a span. `fold` brings the database to a set of live features
  (upserting what changed, recording a moved point, retracting what left the space, pruning old positions), or to one
  partition of them (`partition-of`) when the space is read a page at a time, and
  `query` answers a FeatureQuery: an area, a kind or `*` prefix, a text, a window of time, a page and a cursor, and a
  feature's trail. `newest` picks one version of each feature from a space's entries, as every reader does."
  (:require [clojure.string :as str]
            [datascript.core :as d])
  (:import (ai.badmonkey.agentspaces.a2ui.geo FeatureQuery FeatureQueryResult FeatureQueryResult$TrailPoint GeoFeature)
           (clojure.lang Murmur3)
           (com.fasterxml.jackson.databind ObjectMapper SerializationFeature)
           (java.text Normalizer Normalizer$Form)
           (java.time Duration Instant)
           (java.util Date)))

(set! *warn-on-reflection* true)

(def schema
  "The index's attributes: a feature by its id; a position by its feature, indexed for the trail."
  {:feature/id {:db/unique :db.unique/identity}
   :pos/feature {:db/index true}})

(def default-history
  "How long the index keeps a point's past positions (GEO-X-03)."
  (Duration/ofHours 24))

(def max-positions
  "The most past positions the index keeps for one feature, and the most an answer carries (GEO-X-03): a point that
  moves every sweep for the whole span would otherwise grow without a bound."
  FeatureQueryResult/MAX_TRAIL)

;; Map keys in sorted order: a GeoFeature's maps are immutable maps whose iteration order changes from one JVM to the
;; next, and the fold compares this JSON to find what changed, so a restarted index would otherwise rewrite every
;; unchanged feature.
(def ^ObjectMapper json
  (-> (ObjectMapper.) (.findAndRegisterModules) (.disable SerializationFeature/WRITE_DATES_AS_TIMESTAMPS)
      (.enable SerializationFeature/ORDER_MAP_ENTRIES_BY_KEYS)))

(defn fold-text
  "Text folded for a search: lower case, accents removed."
  ^String [^String s]
  (-> (Normalizer/normalize (or s "") Normalizer$Form/NFD) (str/replace #"\p{M}" "") (str/lower-case)))

(defn- point-of [^GeoFeature f]
  (when (= "Point" (get (.geometry f) "type"))
    (let [c (get (.geometry f) "coordinates")]
      [(double (nth c 0)) (double (nth c 1))])))

(defn feature->tx
  "The datoms of a feature: its entity, keyed by id."
  [^GeoFeature f]
  (let [[w s e n] (vec (.bounds f))]
    {:feature/id (.id f)
     :feature/kind (.kind f)
     :feature/label (.label f)
     :feature/at (Date/from (.at f))
     :feature/west w :feature/south s :feature/east e :feature/north n
     :feature/text (fold-text (str/join " " (concat [(.label f) (.id f)] (map str (vals (.properties f))))))
     :feature/json (.writeValueAsString json f)}))

(defn feature-ids
  "The ids of every feature in the database."
  [db]
  (into #{} (map :v) (d/datoms db :aevt :feature/id)))

(defn- later?
  "Whether GeoFeature `a` was observed after `b`."
  [^GeoFeature a ^GeoFeature b]
  (.isAfter (.at a) (.at b)))

(defn newest
  "One GeoFeature per id from a space's entries ({:value <GeoFeature> :issued <HlcTimestamp>}, as
  `agentspaces.space/read-entries` gives them, with the record as the value): a newer entry with the same id replaces
  the older one, so the entry issued last wins, and the later `at` when two were issued at the same stamp. A writer
  leases each version for a few of its intervals, so a moving object has several live entries at once, and the space
  hands them over in no particular order."
  [entries]
  (->> entries
       (reduce (fn [best {f :value issued :issued}]
                 (let [id (.id ^GeoFeature f)
                       [kept kept-issued] (get best id)
                       c (when kept (compare issued kept-issued))]
                   (if (or (nil? kept) (pos? c) (and (zero? c) (later? f kept)))
                     (assoc best id [f issued])
                     best)))
               {})
       vals
       (mapv first)))

(defn partition-of
  "The partition of `n` that the feature `id` falls in: a stable hash of the id (the same in every JVM), so every
  version of one feature lands in the same partition, and doubling `n` splits partition k into k and k + n."
  [^String id n]
  (Math/floorMod (Murmur3/hashUnencodedChars id) (int n)))

(defn prune
  "The transaction that drops every past position older than `history` at `now`."
  [db ^Instant now ^Duration history]
  (let [cutoff (Date/from (.minus now history))]
    (into [] (keep (fn [d] (when (.before ^Date (:v d) cutoff) [:db/retractEntity (:e d)])))
          (d/datoms db :aevt :pos/at))))

(defn fold
  "The transaction that brings `db` to the live `features` (GeoFeature records, one per id; see `newest`) at `now`:
  each new or changed feature upserted, a point that moved recorded as a past position, each feature the space no
  longer holds retracted, and the positions older than `history` pruned, keeping at most `max-positions` a feature.
  A past position is stamped with the feature's `at`, or with `now` when that is later, so a publisher's future `at`
  cannot keep a position past the span. Options:
  - `:complete? false`: the features are a truncated read of the space. The fold then retracts nothing, since a
    feature missing from the read may still be in the space, and never replaces a stored feature with an older one.
  - `:owns?`: a predicate on a feature id, when the features are one partition of the space (see `partition-of`).
    Only stored features it owns can have left, so only those are retracted.
  - `:prune? false`: leave the old positions to a separate `prune`, so a sweep that folds several partitions scans
    the positions once.
  Returns the tx-data (empty when nothing changed)."
  ([db features now] (fold db features now default-history))
  ([db features now history] (fold db features now history {}))
  ([db features ^Instant now ^Duration history {:keys [complete? owns? prune?] :or {complete? true prune? true}}]
   (let [live (reduce (fn [m ^GeoFeature f]
                        (let [kept (get m (.id f))]
                          (if (and kept (not (later? f kept))) m (assoc m (.id f) f))))
                      {} features)
         upserts (for [[id ^GeoFeature f] live
                       :let [tx (feature->tx f)
                             e (d/entity db [:feature/id id])]
                       :when (and (or (nil? e) (not= (:feature/json e) (:feature/json tx)))
                                  (or complete? (nil? e) (not (.before ^Date (:feature/at tx) (:feature/at e)))))]
                   [tx (when-let [p (point-of f)]
                         (let [before (when e (point-of (.readValue json ^String (:feature/json e) GeoFeature)))
                               at (if (.isAfter (.at f) now) now (.at f))]
                           (when (not= p before)
                             {:pos/feature id :pos/lon (first p) :pos/lat (second p) :pos/at (Date/from at)})))])
         gone (when complete?
                (for [id (feature-ids db) :when (and (not (contains? live id)) (or (nil? owns?) (owns? id)))]
                  [:db/retractEntity [:feature/id id]]))
         cutoff (Date/from (.minus now history))
         old (when prune? (prune db now history))
         ;; a feature that gains a position this time keeps at most max-positions: its oldest go first, and the ones
         ;; past the span do not count, since a prune drops them anyway
         capped (for [[_ p] upserts :when p
                      :let [kept (->> (d/datoms db :avet :pos/feature (:pos/feature p))
                                      (map :e)
                                      (remove #(.before ^Date (:pos/at (d/entity db %)) cutoff)))
                            over (- (inc (count kept)) max-positions)]
                      :when (pos? over)
                      e (take over (sort-by #(.getTime ^Date (:pos/at (d/entity db %))) kept))]
                  e)]
     (vec (concat (map first upserts) (keep second upserts) gone old
                  (map (fn [e] [:db/retractEntity e]) capped))))))

(defn- in-area? [e [w s east n]]
  (and (<= (:feature/west e) east) (>= (:feature/east e) w) (<= (:feature/south e) n) (>= (:feature/north e) s)))

(defn- kind-matches? [^String pattern ^String kind]
  (cond (str/blank? pattern) true
        (str/ends-with? pattern "*") (str/starts-with? kind (subs pattern 0 (dec (count pattern))))
        :else (= pattern kind)))

(defn trail
  "A feature's past positions, oldest first, as TrailPoints: the newest `max-positions` of them."
  [db id]
  (->> (d/q '[:find ?p ?lon ?lat ?at :in $ ?id :where [?p :pos/feature ?id] [?p :pos/lon ?lon] [?p :pos/lat ?lat] [?p :pos/at ?at]] db id)
       (sort-by (fn [[p _ _ ^Date at]] [(.getTime at) p]))
       (take-last max-positions)
       (mapv (fn [[_ lon lat ^Date at]] (FeatureQueryResult$TrailPoint. lon lat (.toInstant at))))))

(defn- answer
  ^FeatureQueryResult [db ^FeatureQuery q ^String folds]
  (let [area (seq (.area q))
        words (remove str/blank? (str/split (fold-text (.text q)) #"\s+"))
        since (some-> (.since q) Date/from)
        until (some-> (.until q) Date/from)
        matches (->> (d/datoms db :aevt :feature/id)
                     (map #(d/entity db (:e %)))
                     (filter (fn [e]
                               (and (kind-matches? (.kind q) (:feature/kind e))
                                    (or (nil? area) (in-area? e (vec area)))
                                    (every? #(str/includes? (:feature/text e) %) words)
                                    (or (nil? since) (not (.before ^Date (:feature/at e) since)))
                                    (or (nil? until) (not (.after ^Date (:feature/at e) until))))))
                     (sort-by (juxt #(- (.getTime ^Date (:feature/at %))) :feature/id)))
        total (count matches)
        offset (or (parse-long (str (.cursor q))) 0)
        page (->> matches (drop offset) (take (.limit q)))
        next-offset (+ offset (count page))]
    (FeatureQueryResult. 1 (.requestId q) (mapv #(.readValue json ^String (:feature/json %) GeoFeature) page) total
                         (if (< next-offset total) (str next-offset) "")
                         (if (str/blank? (.trail q)) [] (trail db (.trail q)))
                         folds)))

(defn query
  "The answer to a FeatureQuery over `db`, the fold of the space `folds` (the default space `features` when not
  given): the matching features newest first (by `at`, then id), a page from the cursor (an offset as text), the total,
  the next cursor (empty at the end), the trail of the feature it names, the question's request id, which ties the
  answer to it, and `folds`. A question about another space gets no features and a total of 0, so a host never draws
  this space's features as that one's."
  (^FeatureQueryResult [db ^FeatureQuery q] (query db q GeoFeature/SPACE))
  (^FeatureQueryResult [db ^FeatureQuery q ^String folds]
   (if-not (.asks q folds)
     (FeatureQueryResult. 1 (.requestId q) [] 0 "" [] folds)
     (answer db q folds))))
