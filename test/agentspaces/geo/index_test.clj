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

(ns agentspaces.geo.index-test
  "The index over an in-memory database (GEO-X-01 to X-03): a fold upserts, records a moved point, retracts what left,
  and prunes old positions; a query narrows by area, kind, text and time, pages with a cursor, and carries a trail."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [agentspaces.geo.index :as index]
            [datascript.core :as d])
  (:import (ai.badmonkey.agentspaces.a2ui.geo FeatureQuery GeoFeature GeoFeatures)
           (ai.badmonkey.agentspaces.common.hlc HlcTimestamp)
           (java.time Duration Instant)))

(def t0 (Instant/parse "2026-11-12T09:00:00Z"))
(defn- at [s] (.plusSeconds t0 s))
(defn- ship [id lon lat secs & {:keys [label props kind] :or {kind "track.ship.cargo"}}]
  (-> (GeoFeatures/point id kind lon lat) (.label (or label id)) (.properties (or props {})) (.at (at secs)) (.build)))
(defn- berth [id]
  (-> (GeoFeatures/polygon id "area.berth" [[[-3.01 53.40] [-3.00 53.40] [-3.00 53.41] [-3.01 53.41] [-3.01 53.40]]]) (.label "Berth 4") (.at t0) (.build)))
(defn- q [& {:keys [area kind text since until limit cursor trail space]}]
  (FeatureQuery. 1 nil area kind text since until (int (or limit 0)) cursor trail space))
(defn- lon-of [^GeoFeature f] (first (get (.geometry f) "coordinates")))
(defn- ids [result] (mapv #(.id ^ai.badmonkey.agentspaces.a2ui.geo.GeoFeature %) (.features ^ai.badmonkey.agentspaces.a2ui.geo.FeatureQueryResult result)))

(deftest a-fold-upserts-records-a-move-retracts-what-left-and-prunes
  (let [conn (d/create-conn index/schema)
        fold! (fn [fs now] (let [tx (index/fold @conn fs now)] (when (seq tx) (d/transact! conn tx)) tx))]
    (fold! [(ship "s1" -3.0 53.4 0 :label "MV Northgate") (berth "b4")] (at 0))
    (is (= #{"s1" "b4"} (index/feature-ids @conn)))
    (is (= 1 (count (index/trail @conn "s1"))) "a new point's first position")
    (is (empty? (fold! [(ship "s1" -3.0 53.4 0 :label "MV Northgate") (berth "b4")] (at 1))) "nothing changed, nothing written")
    (fold! [(ship "s1" -3.05 53.42 60 :label "MV Northgate") (berth "b4")] (at 60))
    (is (= [[-3.0 53.4] [-3.05 53.42]] (mapv (juxt #(.lon %) #(.lat %)) (index/trail @conn "s1"))) "the move is a past position")
    (fold! [(ship "s1" -3.05 53.42 60 :label "MV Northgate")] (at 61))
    (is (= #{"s1"} (index/feature-ids @conn)) "the berth left the space")
    (let [tx (index/fold @conn [(ship "s1" -3.05 53.42 60 :label "MV Northgate")] (.plus (at 61) (Duration/ofHours 25)))]
      (d/transact! conn tx)
      (is (empty? (index/trail @conn "s1")) "positions past the span are pruned"))))

(deftest a-query-narrows-pages-and-carries-a-trail
  (let [conn (d/create-conn index/schema)
        fs (concat [(ship "s1" -3.01 53.405 300 :label "MV Northgate" :props {"mmsi" "235012345"})
                    (ship "s2" -3.04 53.44 200 :label "Ålesund Pilot" :kind "track.ship.tanker")
                    (ship "far" 2.35 48.85 100 :label "Paris barge")
                    (ship "tug" -3.02 53.41 50 :label "Tug Nine" :kind "track.tug")
                    (berth "b4")])]
    (d/transact! conn (index/fold @conn fs (at 300)))
    (is (= ["s1" "s2" "far" "tug" "b4"] (ids (index/query @conn (q)))) "newest first")
    (is (= ["s1" "s2" "tug" "b4"] (ids (index/query @conn (q :area [-3.1 53.35 -2.9 53.5])))) "an area")
    (is (= ["s1" "s2" "far"] (ids (index/query @conn (q :kind "track.ship*")))) "a kind prefix")
    (is (= ["s2"] (ids (index/query @conn (q :text "alesund")))) "folded text")
    (is (= ["s1"] (ids (index/query @conn (q :text "235012345")))) "a property's value")
    (is (= ["s1" "s2"] (ids (index/query @conn (q :since (at 150))))) "since")
    (is (= ["tug" "b4"] (ids (index/query @conn (q :until (at 60))))) "until")
    (testing "a page and a cursor"
      (let [p1 (index/query @conn (q :limit 2))
            p2 (index/query @conn (q :limit 2 :cursor (.next p1)))
            p3 (index/query @conn (q :limit 2 :cursor (.next p2)))]
        (is (= [["s1" "s2"] 5 "2"] [(ids p1) (.total p1) (.next p1)]))
        (is (= ["far" "tug"] (ids p2)))
        (is (= [["b4"] ""] [(ids p3) (.next p3)]) "the last page has no cursor")))
    (is (= 1 (count (.positions (index/query @conn (q :trail "s1" :limit 1))))))
    (let [asked (FeatureQuery. 1 "r-7" nil nil nil nil nil 0 nil nil nil)]
      (is (= "r-7" (.requestId (index/query @conn asked))) "the answer carries its question's request id"))))

(deftest the-newest-entry-of-an-id-wins
  ;; a writer leases each version for a few intervals, so the space holds several versions of a moving object, in no
  ;; particular order: the one issued last wins, and the later at breaks a tie
  (let [hlc (fn [ms] (HlcTimestamp. (+ 1762938000000 ms) 0 "peer-a"))
        v1 (ship "s1" -3.00 53.4 0) v2 (ship "s1" -3.05 53.4 60) v3 (ship "s1" -3.10 53.4 120)
        entries [{:value v2 :issued (hlc 2)} {:value v3 :issued (hlc 3)} {:value v1 :issued (hlc 1)} {:value (ship "s2" 1 1 0) :issued (hlc 1)}]]
    (doseq [order [entries (reverse entries) (shuffle entries)]]
      (let [picked (into {} (map (fn [^GeoFeature f] [(.id f) f])) (index/newest order))]
        (is (= 2 (count picked)))
        (is (= -3.10 (lon-of (picked "s1"))) "the entry issued last")))
    (is (= -3.05 (lon-of (first (index/newest [{:value v2 :issued (hlc 2)} {:value v1 :issued (hlc 2)}]))))
        "the later at when the stamps tie")
    (let [conn (d/create-conn index/schema)]
      (d/transact! conn (index/fold @conn [v1 v3 v2] (at 120)))
      (is (= -3.10 (lon-of (first (.features (index/query @conn (q)))))) "fold keeps the later at of duplicates it is handed"))))

(deftest a-future-at-cannot-outlive-the-span-and-a-trail-is-capped
  (let [conn (d/create-conn index/schema)
        fold! (fn [fs now] (let [tx (index/fold @conn fs now)] (when (seq tx) (d/transact! conn tx)) tx))
        future-ship (fn [lon] (-> (GeoFeatures/point "s9" "track.ship" lon 53.4) (.at (Instant/parse "9999-01-01T00:00:00Z")) (.build)))]
    (fold! [(future-ship -3.0)] (at 0))
    (fold! [(future-ship -3.1)] (at 2))
    (is (= [(at 0) (at 2)] (mapv #(.at %) (index/trail @conn "s9"))) "a position is stamped no later than the sweep")
    (fold! [(future-ship -3.2)] (.plus (at 2) (Duration/ofHours 25)))
    (is (= 1 (count (index/trail @conn "s9"))) "the future at did not keep the old positions past the span"))
  (with-redefs [index/max-positions 3]
    (let [conn (d/create-conn index/schema)]
      (doseq [i (range 6)]
        (d/transact! conn (index/fold @conn [(ship "s1" (- (* i 0.01)) 53.4 i)] (at i))))
      (is (= [(at 3) (at 4) (at 5)] (mapv #(.at %) (index/trail @conn "s1"))) "the newest positions are kept"))))

(deftest a-truncated-read-retracts-nothing-and-never-goes-back
  (let [conn (d/create-conn index/schema)]
    (d/transact! conn (index/fold @conn [(ship "s1" -3.0 53.4 60) (ship "s2" -3.1 53.4 60)] (at 60)))
    (let [tx (index/fold @conn [(ship "s1" -3.2 53.4 0)] (at 61) index/default-history {:complete? false})]
      (is (empty? tx) "s2 is not retracted, and s1's older version does not replace the stored one"))
    (let [tx (index/fold @conn [(ship "s1" -3.3 53.4 120)] (at 121) index/default-history {:complete? false})]
      (d/transact! conn tx)
      (is (= #{"s1" "s2"} (index/feature-ids @conn)))
      (is (= -3.3 (lon-of (first (filter #(= "s1" (.id ^GeoFeature %)) (.features (index/query @conn (q)))))))
          "a newer version still replaces the stored one"))
    (d/transact! conn (index/fold @conn [(ship "s1" -3.3 53.4 120)] (at 122)))
    (is (= #{"s1"} (index/feature-ids @conn)) "a complete read retracts what left")))

(deftest the-stored-json-has-its-map-keys-in-order
  ;; a GeoFeature's maps iterate in an order that changes from one JVM to the next; sorted keys keep a restarted
  ;; index from rewriting every unchanged feature
  (let [f (ship "s1" -3.0 53.4 0 :props {"zeta" 1 "alpha" 2 "mid" 3})
        js (:feature/json (index/feature->tx f))]
    (is (str/includes? js "\"geometry\":{\"coordinates\":[-3.0,53.4],\"type\":\"Point\"}"))
    (is (str/includes? js "\"properties\":{\"alpha\":2,\"mid\":3,\"zeta\":1}"))))

(deftest a-question-about-another-space-gets-nothing
  (let [conn (d/create-conn index/schema)]
    (d/transact! conn (index/fold @conn [(ship "s1" -3.0 53.4 0)] (at 0)))
    (let [r (index/query @conn (q :space "public-pins") "features")]
      (is (= [[] 0 "features"] [(ids r) (.total r) (.folds r)]) "no features, and the space the index folds"))
    (let [r (index/query @conn (q :space "features") "features")]
      (is (= [["s1"] "features"] [(ids r) (.folds r)])))
    (let [r (index/query @conn (q) "tracks")]
      (is (= [["s1"] "tracks"] [(ids r) (.folds r)]) "a question that names no space asks the folded one"))))

(deftest a-partition-holds-every-version-of-its-features-and-splits-in-two
  (let [ids (map #(str "ship-" %) (range 500))]
    (is (every? #(= (index/partition-of % 4) (index/partition-of % 4)) ids) "the same id, the same partition")
    (is (= 4 (count (set (map #(index/partition-of % 4) ids)))) "every partition is used")
    (is (every? #(contains? #{(index/partition-of % 4) (+ 4 (index/partition-of % 4))} (index/partition-of % 8)) ids)
        "doubling splits partition k into k and k + n")
    (is (every? #(zero? (index/partition-of % 1)) ids) "one partition holds everything")))

(deftest a-partition-fold-retracts-only-what-it-owns
  (let [conn (d/create-conn index/schema)
        fs (map #(ship (str "s" %) -3.0 53.4 0) (range 20))
        part0 (fn [id] (zero? (index/partition-of id 2)))]
    (d/transact! conn (index/fold @conn fs (at 0)))
    ;; partition 0 read whole, with one of its features gone: only that one is retracted, though the read holds none
    ;; of partition 1's features
    (let [[gone & kept] (filter #(part0 (.id ^GeoFeature %)) fs)
          tx (index/fold @conn kept (at 1) index/default-history {:owns? part0})]
      (is (= [[:db/retractEntity [:feature/id (.id ^GeoFeature gone)]]] tx))
      (d/transact! conn tx)
      (is (= 19 (count (index/feature-ids @conn)))))))

(deftest prune-is-the-folds-own-and-can-run-apart
  (let [conn (d/create-conn index/schema)
        later (.plus (at 1) (Duration/ofHours 25))]
    (d/transact! conn (index/fold @conn [(ship "s1" -3.0 53.4 0)] (at 0)))
    (is (= 1 (count (index/trail @conn "s1"))))
    (is (empty? (index/fold @conn [(ship "s1" -3.0 53.4 0)] later index/default-history {:prune? false}))
        "without pruning, an unchanged feature writes nothing")
    (let [tx (index/prune @conn later index/default-history)]
      (is (= 1 (count tx)))
      (is (= tx (index/fold @conn [(ship "s1" -3.0 53.4 0)] later))))))
