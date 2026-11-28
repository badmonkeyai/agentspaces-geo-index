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

(ns agentspaces.geo.index.paging-test
  "The sweep over a space larger than one read: with a small `:limit`, the agent splits the space into partitions until
  every read is complete, folds every live feature, retracts a feature that left, and then writes nothing on later
  sweeps. A local space stands in for the replicated one, since the reads are the same Space API."
  (:require [clojure.test :refer [deftest is testing]]
            [agentspaces.geo.index :as index]
            [agentspaces.core :as core]
            [agentspaces.geo.index.agent :as agent]
            [agentspaces.space :as space]
            [datascript.core :as d])
  (:import (ai.badmonkey.agentspaces.a2ui.geo GeoFeature GeoFeatures)
           (java.time Instant)))

(def t0 (Instant/parse "2026-11-13T09:00:00Z"))

(defn- ship [id lon secs]
  (-> (GeoFeatures/point id "track.ship.cargo" lon 53.4) (.label id) (.at (.plusSeconds t0 secs)) (.build)))

(defn- state [features & {:keys [limit pages max-partitions] :or {limit 10 pages 2 max-partitions 64}}]
  {:conn (d/create-conn index/schema) :features features :limit limit :pages pages :max-partitions max-partitions
   :paging (atom (agent/initial-paging)) :truncated (atom false) :history index/default-history})

(defn- sweeps!
  "Runs `n` sweeps and returns the datoms they wrote."
  [st n]
  (reduce + (repeatedly n #(agent/sweep! st))))

(defn- settle!
  "Sweeps until a whole pass writes nothing and leaves the partitions as they were; returns the sweeps it took."
  [st]
  (loop [i 0]
    (let [passes (:partitions @(:paging st))
          written (sweeps! st (max 1 (quot (+ passes (dec (:pages st))) (:pages st))))]
      (cond (and (zero? written) (= passes (:partitions @(:paging st)))) i
            (< i 200) (recur (inc i))
            :else (throw (ex-info "the index did not settle" {:paging @(:paging st)}))))))

(defn- lon-in-db [st id]
  (first (get (.geometry ^GeoFeature (.readValue index/json ^String (:feature/json (d/entity @(:conn st) [:feature/id id])) GeoFeature))
              "coordinates")))

(defn- ships!
  "A local space of 60 ships, 80 entries: a third of them moved and hold two live versions each, as a publisher's
  overlapping leases leave them. Returns the space, the ids, and `leave!`, which cancels every entry of the given ids."
  []
  (let [features (space/local "features")
        ids (mapv #(str "ship-" %) (range 60))
        written (doall (for [id ids] [id (space/write! features (ship id -3.0 0) {:lease "10m"})]))
        moved (doall (for [id (take 20 ids)] [id (space/write! features (ship id -3.5 60) {:lease "10m"})]))
        handles (reduce (fn [m [id h]] (update m id (fnil conj []) h)) {} (concat written moved))]
    {:features features :ids ids :leave! (fn [gone] (doseq [id gone h (handles id)] (space/cancel! h)))}))

(defn- seeded
  "A state whose database already holds every ship, folded by one complete read, with the paging back at one partition,
  as an index restarted on its ref finds it."
  [features & opts]
  (let [st (apply state features opts)]
    (agent/sweep! (assoc st :limit 1000))
    (reset! (:paging st) (agent/initial-paging))
    st))

(defn- with-err
  "Runs `f` with the error stream captured; returns [what f returned, what it printed there]."
  [f]
  (let [w (java.io.StringWriter.)
        v (binding [*err* w] (f))]
    [v (str w)]))

(defn- warnings [^String err]
  (count (re-seq #"geo index: a partition of the space holds" err)))

(deftest a-space-larger-than-one-read-is-folded-whole
  (let [{:keys [features ids leave!]} (ships!)]
    (let [st (state features)]
      (testing "a first sweep is cut at the limit, retracts nothing, and splits the space"
        (agent/sweep! st)
        (is (= 2 (:partitions @(:paging st))))
        (is (<= (count (index/feature-ids @(:conn st))) 10)))
      (settle! st)
      (is (= (set ids) (index/feature-ids @(:conn st))) "every live feature is in the index, 80 entries read 10 at most")
      (is (>= (:partitions @(:paging st)) 8) "80 entries at 10 a read need at least eight partitions")
      (is (every? #(= -3.5 (lon-in-db st %)) (take 20 ids)) "a moved feature's newest version, though its versions came in two reads' worth of entries")
      (is (every? #(= -3.0 (lon-in-db st %)) (drop 20 ids)))
      (is (false? @(:truncated st)))

      (testing "nothing flaps: later passes write nothing and keep the partitions"
        (let [parts (:partitions @(:paging st))]
          (is (zero? (sweeps! st (* 3 (quot parts (:pages st))))))
          (is (= parts (:partitions @(:paging st))))
          (is (= (set ids) (index/feature-ids @(:conn st))))))

      (testing "a feature that left the space is retracted once its partition is read whole"
        (leave! (drop 50 ids))
        (settle! st)
        (is (= (set (take 50 ids)) (index/feature-ids @(:conn st))))
        (is (zero? (sweeps! st (:partitions @(:paging st)))) "and stays retracted"))

      (testing "a space that shrank is read in fewer partitions, and its features stay"
        (leave! (remove #{"ship-3" "ship-25"} (take 50 ids)))
        (settle! st)
        (is (= 1 (:partitions @(:paging st))) "three entries fit one read")
        (is (= #{"ship-3" "ship-25"} (index/feature-ids @(:conn st))))
        (is (= -3.5 (lon-in-db st "ship-3")))))))

(deftest a-cut-read-keeps-what-the-index-holds
  (let [{:keys [features ids]} (ships!)
        st (seeded features)
        moved (take 20 ids)]
    (is (= (set ids) (index/feature-ids @(:conn st))))
    ;; the local space hands its entries over in the order written, so a read cut at 10 holds the first versions of
    ;; ships that moved later: the case where a fold could regress a stored feature to an older one
    (is (some (fn [e] (and (some #{(.id ^GeoFeature (:value e))} moved) (= -3.0 (first (get (.geometry ^GeoFeature (:value e)) "coordinates")))))
              (map #(update % :value core/raw) (space/read-entries features GeoFeature {:limit 10})))
        "the cut read holds an older version of a moved ship")
    (let [written (agent/sweep! st)]
      (is (= 2 (:partitions @(:paging st))) "the read was cut, so the partitions doubled")
      (is (zero? written) "a cut read through the agent writes nothing over features it already holds")
      (is (= (set ids) (index/feature-ids @(:conn st))) "and retracts none of the 50 the read left out")
      (is (every? #(= -3.5 (lon-in-db st %)) moved) "nor regresses a moved ship to the older version in the read"))))

(deftest a-sweep-reads-at-most-pages-partitions-each-once
  (let [{:keys [features ids leave!]} (ships!)
        st (state features :pages 3)
        sweep-reads (atom [])
        original agent/live-features]
    ;; every read the sweep makes goes through live-features, so counting its calls counts the sweep's reads
    (with-redefs [agent/live-features (fn [space limit partitions part]
                                        (swap! sweep-reads (fn [v] (conj (pop v) (conj (peek v) [partitions part]))))
                                        (original space limit partitions part))]
      (let [sweep! #(do (swap! sweep-reads conj []) (agent/sweep! st))]
        (dotimes [_ 40] (sweep!))
        (leave! (drop 30 ids))
        (dotimes [_ 40] (sweep!))))
    (let [per-sweep @sweep-reads]
      (is (= 80 (count per-sweep)))
      (is (every? #(<= 1 (count %) 3) per-sweep) "one read at least, :pages (3) at most")
      (is (every? #(apply distinct? %) per-sweep) "no partition read twice in one sweep")
      (is (some #(= 3 (count %)) per-sweep) "a sweep uses its whole budget when the pass allows")
      (is (some #(< (count %) (min 3 (ffirst %))) per-sweep) "and stops at the end of a pass, not reading on into the next"))
    (is (= (set (take 30 ids)) (index/feature-ids @(:conn st))))))

(deftest a-read-cut-at-the-ceiling-keeps-its-features-and-warns-once
  (let [{:keys [features ids leave!]} (ships!)
        st (seeded features :max-partitions 1)]
    (testing "at one partition a cut read stays cut, keeps every feature, and warns once over many sweeps"
      (let [[written err] (with-err #(sweeps! st 6))]
        (is (zero? written))
        (is (= 1 (:partitions @(:paging st))))
        (is (= (set ids) (index/feature-ids @(:conn st))))
        (is (every? #(= -3.5 (lon-in-db st %)) (take 20 ids)))
        (is (true? @(:truncated st)))
        (is (= 1 (warnings err)) err)))
    (testing "a space that shrank under the limit is read whole: what left is retracted and the warning resets"
      (leave! (remove (set (map #(str "ship-" %) (range 30 35))) ids))
      (let [[_ err] (with-err #(sweeps! st 3))]
        (is (= (set (map #(str "ship-" %) (range 30 35))) (index/feature-ids @(:conn st))))
        (is (false? @(:truncated st)))
        (is (zero? (warnings err)))))
    (testing "a space that grows past the limit again warns again, once"
      (doseq [i (range 100 110)] (space/write! features (ship (str "ship-" i) -2.0 0) {:lease "10m"}))
      (let [[_ err] (with-err #(sweeps! st 4))]
        (is (true? @(:truncated st)))
        (is (= 1 (warnings err)) err)))))

(deftest the-partitions-never-pass-max-partitions
  (doseq [[max-partitions ceiling] [[3 2] [6 4] [1 1]]]
    (let [{:keys [features ids]} (ships!)
          st (state features :max-partitions max-partitions)
          seen (atom #{})
          [_ err] (with-err #(dotimes [_ 30] (agent/sweep! st) (swap! seen conj (:partitions @(:paging st)))))]
      (is (= ceiling (apply max @seen)) (str "at :max-partitions " max-partitions ", the largest power of two not above it"))
      (is (true? @(:truncated st)) "80 entries at 10 a read stay cut at that ceiling")
      (is (= 1 (warnings err)) err)
      (is (re-find (re-pattern (str "at " ceiling " partitions \\(:max-partitions " max-partitions "\\)")) err)
          "the warning names the count the agent runs at")
      (is (<= (count (index/feature-ids @(:conn st))) (count ids))))))
