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

(ns agentspaces.geo.index.agent-test
  "The index agent between two peers (GEO-X-01, X-02): one peer publishes GeoFeatures and asks; the other folds them
  into a DataScript database on its persistent ref and answers a FeatureQuery as a remote action."
  (:require [clojure.string]
            [clojure.test :refer [deftest is testing]]
            [datascript.core]
            [agentspaces.core :as core]
            [agentspaces.fleet :as fleet]
            [agentspaces.geo.index :as index]
            [agentspaces.geo.index.agent :as agent]
            [agentspaces.remote :as remote]
            [agentspaces.space :as space])
  (:import (ai.badmonkey.agentspaces.a2ui.geo GeoFeature GeoFeatures)
           (ai.badmonkey.agentspaces.peering.gossip GossipBus$RumorHandler)
           (ai.badmonkey.agentspaces.peering.node GroupRuntime)
           (ai.badmonkey.agentspaces.space.replicated ReplicatedSpace)
           (java.net ServerSocket)
           (java.time Instant)))

(defn- free-port [] (with-open [s (ServerSocket. 0)] (.getLocalPort s)))
(defn- await-truthy [ms f]
  (let [deadline (+ (System/nanoTime) (* ms 1000000))]
    (loop [] (or (f) (when (< (System/nanoTime) deadline) (Thread/sleep 100) (recur))))))

(defn- config [port seed-port]
  {:bind (str "127.0.0.1:" port)
   :tick "200ms"
   :agents true
   ;; a pack store of its own per peer and run: the default path (~/.agentspaces/pdt/<group>) is shared by every peer of
   ;; the group on this host and outlives the run, so an index would restore the database an earlier run left there
   :pdt {:store {:kind :pack :path (str (java.nio.file.Files/createTempDirectory
                                          "geo-index-pdt" (make-array java.nio.file.attribute.FileAttribute 0)))}}
   :schema-registry (agent/schema-registry)
   :group {:name "geo-index" :founding "geo-index-v1"
           :seeds (if seed-port [(str "127.0.0.1:" seed-port)] [])
           :membership-tuning {:ttl "30s" :probe "2s" :indirect 2}
           :spaces [{:name "features" :settle "150ms"} {:name "featureQueries" :settle "150ms"}]}})

(deftest the-index-folds-the-features-space-and-answers-a-remote-query
  (let [port-a (free-port) port-b (free-port)
        a (fleet/start (config port-a nil))
        b (fleet/start (config port-b port-a))]
    (try
      (let [features (fleet/space b "features")
            now (Instant/now)]
        (doseq [[id lon lat label] [["s2" -3.04 53.44 "Saint Brendan"] ["far" 2.35 48.85 "Paris barge"]]]
          (space/write! features (-> (GeoFeatures/point id "track.ship.cargo" lon lat) (.label label) (.at now) (.build)) {:lease "5m"}))
        ;; s1 moves: six versions live at once under their leases, which the replicated space hands over in hash
        ;; order; the index keeps the one issued last
        (doseq [[i lon] (map-indexed vector [-3.0 -3.002 -3.004 -3.006 -3.008 -3.01])]
          (space/write! features (-> (GeoFeatures/point "s1" "track.ship.cargo" lon 53.405) (.label "MV Northgate")
                                     (.at (.minusSeconds now (- 60 (* i 10)))) (.build)) {:lease "5m"}))
        ;; eight entries and a limit of seven: the index reads the replicated space in partitions, through a field
        ;; matcher the space runs
        (let [index (agent/start! a {:every "500ms" :limit 7})]
          (is (await-truthy 30000 #(= 3 (count (agentspaces.geo.index/feature-ids @(:conn index))))) "the index folded the space")
          (is (await-truthy 30000 #(< 1 (:partitions @(:paging index)))) "a read cut at the limit split the space")
          (is (await-truthy 30000 #(clojure.string/includes? (str (:feature/json (datascript.core/entity @(:conn index) [:feature/id "s1"]))) "-3.01,"))
              "the index settled on the newest version of s1 once all six arrived")
          (is (= 6 (count (filter #(= "s1" (.id ^GeoFeature (core/raw (:value %)))) (space/read-entries features GeoFeature {:limit 100}))))
              "six live versions of s1")
          (is (await-truthy 30000 #(seq (remote/actions b))) "the action is on the card")
          (let [action (first (filter #(= "featureindex_FeatureQuery" (:name %)) (remote/actions b)))
                answer (remote/invoke! b action {:schemaVersion 1 :requestId "q-1" :area [-3.1 53.35 -2.9 53.5] :kind "track.ship*" :text "" :limit 10 :cursor "" :trail "s1"} {:timeout "30s"})]
            (is (= 2 (:total answer)) (str answer))
            (is (= #{"s1" "s2"} (set (map #(.id ^ai.badmonkey.agentspaces.a2ui.geo.GeoFeature %) (:features answer)))))
            (is (= "q-1" (:requestId answer)))
            (is (= "features" (:folds answer)) "the answer names the space the index folds")
            (is (= -3.01 (first (get (.geometry ^GeoFeature (first (filter #(= "s1" (.id ^GeoFeature %)) (:features answer)))) "coordinates")))
                "the newest version of s1")
            (is (= -3.01 (.lon ^ai.badmonkey.agentspaces.a2ui.geo.FeatureQueryResult$TrailPoint (last (:positions answer)))) "the trail ends at the newest version")
            (let [elsewhere (remote/invoke! b action {:schemaVersion 1 :requestId "q-2" :kind "track.ship*" :limit 10 :space "public-pins"} {:timeout "30s"})]
              (is (= [0 [] "features"] [(:total elsewhere) (vec (:features elsewhere)) (:folds elsewhere)])
                  "a question about another space gets nothing, and the space the index folds")))
          (agent/stop! index)))
      (finally (fleet/stop! b) (fleet/stop! a)))))

(defn- lon-of [conn id]
  (some-> (:feature/json (datascript.core/entity @conn [:feature/id id]))
          (#(.readValue index/json ^String % GeoFeature))
          (#(first (get (.geometry ^GeoFeature %) "coordinates")))))

(defn- ship [id lon at]
  (-> (GeoFeatures/point id "track.ship.cargo" lon 53.4) (.label id) (.at at) (.build)))

(deftest the-index-ends-right-when-a-features-batch-carries-a-write-and-a-withdrawal-of-one-feature
  ;; R1 probe P13 (reviews/RBE-REGRESSION-MATRIX.md §3; replication by entry phase 1, RE-M-08): the index peer hears
  ;; the features space only by anti-entropy (its rumour handler for the space drops every item), so the publisher's
  ;; changes reach it as one PULL_RESP whose events fire after the whole batch: a moved ship's new version WRITTEN and
  ;; its old version EXPIRED (cancelled), a ship that left EXPIRED, a ship written and withdrawn while the index peer was
  ;; deaf, and a new ship. The index folds by reading the space, not by its events, so the order inside the batch cannot
  ;; matter; it must end on the moved ship's new position with both on its trail, without the ship that left or the
  ;; one that came and went, and with the new ship.
  (let [port-a (free-port) port-b (free-port)
        a (fleet/start (config port-a nil))
        b (fleet/start (config port-b port-a))]
    (try
      (let [published (fleet/space b "features")
            ^ReplicatedSpace folded (fleet/space a "features")
            t0 (.minusSeconds (Instant/now) 120)
            x1 (space/write! published (ship "x" -3.0 t0) {:lease "5m"})
            y (space/write! published (ship "y" -3.2 t0) {:lease "5m"})
            index (agent/start! a {:every "300ms"})
            events (atom [])
            pulls #(.pullRespReceived (.pacingSignals (.gossip ^GroupRuntime (:runtime a))))]
        (try
          (is (await-truthy 30000 #(= #{"x" "y"} (index/feature-ids @(:conn index)))) "the index folded both ships")
          (space/notify! folded GeoFeature (fn [{:keys [kind entry-id]}]
                                             (swap! events conj {:kind kind :entry entry-id :known (.knownEntries folded)})))
          (.replaceHandler (.gossip ^GroupRuntime (:runtime a)) "space:features"
                           (reify GossipBus$RumorHandler (onItem [_ _ _ _])))
          (let [before (pulls)]
            (space/write! published (ship "x" -3.5 (.plusSeconds t0 60)) {:lease "5m"})
            (space/cancel! x1)
            (space/cancel! y)
            (space/cancel! (space/write! published (ship "z" -3.9 t0) {:lease "5m"}))
            (space/write! published (ship "w" -2.0 (.plusSeconds t0 60)) {:lease "5m"})
            (is (await-truthy 30000 #(and (= #{"x" "w"} (index/feature-ids @(:conn index))) (= -3.5 (lon-of (:conn index) "x"))))
                "the moved ship at its new position, the new ship, and neither the ship that left nor the one that came and went")
            (testing "the changes came in one pull"
              (is (> (pulls) before))
              (is (some (fn [[_ group]] (let [kinds (set (map :kind group))] (and (kinds :written) (kinds :expired))))
                        (group-by :known @events))
                  (str "a WRITTEN and an EXPIRED fired over one snapshot, so after one batch: " @events)))
            (is (= [-3.0 -3.5] (mapv #(.lon ^ai.badmonkey.agentspaces.a2ui.geo.FeatureQueryResult$TrailPoint %)
                                     (index/trail @(:conn index) "x")))
                "the trail holds the old position and ends at the new one")
            (Thread/sleep 1000)
            (is (= #{"x" "w"} (index/feature-ids @(:conn index))) "and stays so"))
          (finally (agent/stop! index))))
      (finally (fleet/stop! b) (fleet/stop! a)))))

(deftest a-sweep-over-more-than-twenty-thousand-entries-keeps-the-first-read-and-then-folds-them-all
  ;; R1 probe P13, the second half: the default sweep reads at most 20,000 entries a partition. Over a replicated
  ;; space of 20,500 the first read is cut, and the subset it keeps is the first 20,000 entries in the space's read
  ;; order (the live index's order, not the order written or the newest): the index folds exactly those, retracts
  ;; nothing, and doubles the partitions, and the next pass reads both halves whole and folds every feature.
  (let [sys (fleet/start (config (free-port) nil))]
    (try
      (let [features (fleet/space sys "features")
            n 20500
            at (Instant/now)
            ids (mapv #(format "ship-%05d" %) (range n))
            _ (doseq [id ids] (space/write! features (ship id -3.0 at) {:lease "30m"}))
            read-ids (fn [] (mapv #(.id ^GeoFeature (core/raw (:value %)))
                                  (space/read-entries features GeoFeature {:limit 20000})))
            first-read (read-ids)
            st {:conn (datascript.core/create-conn index/schema) :features features :limit 20000 :pages 4
                :max-partitions 1024 :paging (atom (agent/initial-paging)) :truncated (atom false)
                :history index/default-history}
            started (System/nanoTime)]
        (is (= 20000 (count first-read)))
        (is (= first-read (read-ids)) "the read order is stable while the space does not change")
        (testing "the cut read: the index keeps exactly the entries it read, and the partitions double"
          (agent/sweep! st)
          (is (= (set first-read) (index/feature-ids @(:conn st))))
          (is (= 2 (:partitions @(:paging st)))))
        (println "P13: the cut read of 20,000 of" n "kept" (count (remove (set first-read) (take 500 ids)))
                 "of the first 500 written out and" (count (remove (set first-read) (take-last 500 ids)))
                 "of the last 500 out; sweep" (quot (- (System/nanoTime) started) 1000000) "ms")
        (testing "the next pass reads both partitions whole and folds every feature"
          (agent/sweep! st)
          (is (= (set ids) (index/feature-ids @(:conn st))))
          (is (= 2 (:partitions @(:paging st))))
          (is (false? @(:truncated st)))))
      (finally (fleet/stop! sys)))))
