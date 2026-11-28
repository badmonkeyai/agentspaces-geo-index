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

(ns agentspaces.geo.index.agent
  "The feature index agent (srad/agentspaces-geo.md GEO-X-01 to X-03): it folds the group's `features` space into a
  DataScript database on a persistent ref (agentspaces-datascript), so every member reads the same database and a
  restarted index comes back without a replay; it keeps each point's past positions for a span; and it answers a
  FeatureQuery taken from `featureQueries` as its card's action `query`, which any member invokes as a remote action
  (a host filling pages does, GEO-X-02). The page never needs the index (GEO-X-04).

      (def system (fleet/start {... :pdt {:store {:kind :pack}}
                                :schema-registry (agent/schema-registry)
                                :group {... :spaces [{:name \"features\"} {:name \"featureQueries\"}]}}))
      (def index (agent/start! system {}))
      (agent/stop! index)"
  (:require [agentspaces.agents :as agents :refer [defagent]]
            [agentspaces.core :as core]
            [agentspaces.datascript :as pdt-ds]
            [agentspaces.fleet :as fleet]
            [agentspaces.geo.index :as index]
            [agentspaces.space :as space]
            [datascript.core :as d])
  (:import (ai.badmonkey.agentspaces.a2ui.geo FeatureQuery FeatureQueryResult GeoFeature GeoRecords)
           (ai.badmonkey.agentspaces.space.local NamespaceSchemaRegistry)
           (java.time Duration Instant)
           (java.util.concurrent Executors ScheduledExecutorService TimeUnit)))

(set! *warn-on-reflection* true)

(defn schema-registry
  "A registry naming the geo records by their open IRIs, as every client names them; pass it as the
  system's `:schema-registry`."
  []
  (NamespaceSchemaRegistry/of GeoRecords/PACKAGE_MAPPING))

(def ^:private current
  "The database the agent's action reads and the space it folds ({:conn :space}); one index per process."
  (atom nil))

(defagent FeatureIndex
  {:description "Answers questions about the group's GeoFeatures: an area, a kind, a text, a window of time, a page at a time, and a feature's past positions."
   :goals ["features.query"]}
;; an answer may carry thousands of features through a replicated space, and an asker waits seconds for it at most,
  ;; so it is leased for a few seconds and gone soon after it served
  (take query [^FeatureQuery q] {:space "featureQueries" :lease "5s"}
    ^FeatureQueryResult
    (let [{:keys [conn space]} @current]
      ;; a take hands its input over as a map, the record under its metadata (agentspaces.core/raw)
      (if conn
        (index/query @conn (core/raw q) space)
        (FeatureQueryResult. 1 (.requestId ^FeatureQuery (core/raw q)) [] 0 "" [] "")))))

(defn live-features
  "The GeoFeatures the space holds now, one per id (the newest, `index/newest`), and whether the read was complete: a
  read that reached `limit` entries may have left some out. With `partitions` above 1 it reads only the features whose
  ids fall in partition `part` (`index/partition-of`): the core's reads have no cursor, but a template's field matcher
  runs in the space, so a partition is one bounded read and holds every version of each feature it holds. An entry
  that does not decode as a GeoFeature is left out, as every reader leaves it. `:entries` is the count the read gave."
  ([features-space limit] (live-features features-space limit 1 0))
  ([features-space limit partitions part]
   (let [opts (cond-> {:limit limit}
                (> partitions 1) (assoc :where {:id (fn [id] (and (string? id) (= part (index/partition-of id partitions))))}))
         entries (space/read-entries features-space GeoFeature opts)]
     {:features (index/newest (keep (fn [e] (let [v (core/raw (:value e))]
                                              (when (instance? GeoFeature v) (assoc e :value v))))
                                    entries))
      :complete? (< (count entries) limit)
      :entries (count entries)})))

(defn initial-paging
  "Where a sweep starts: one partition, at its start, with no reads counted in the pass."
  []
  {:partitions 1 :next 0 :counts [] :cut? false})

(defn- merged
  "The partition count a pass's per-partition entry `counts` merge down to: halving joins partition k with k + n/2, and
  the sweep halves while every joined pair read under half the limit. Half, not the whole limit, leaves room for the
  space to grow, so the count does not swing back and forth between two values."
  [counts limit]
  (loop [counts (vec counts)]
    (let [n (count counts) half (quot n 2)]
      (if (and (even? n) (> n 1)
               (every? #(< (+ (counts %) (counts (+ % half))) (quot limit 2)) (range half)))
        (recur (mapv #(+ (counts %) (counts (+ % half))) (range half)))
        n))))

(defn- can-double?
  "Whether `partitions` may double without passing `max-partitions`. The partitions are always a power of two, since
  doubling splits each partition in two (`index/partition-of`), so the ceiling in effect is the largest power of two
  not above `max-partitions`."
  [partitions max-partitions]
  (<= (* 2 (long partitions)) (long max-partitions)))

(defn- next-paging
  "The paging after one partition's read. A cut read doubles the partitions and starts a new pass, while doubling stays
  within `max-partitions` (`can-double?`). At the end of a pass the partitions merge back while the merged reads stay
  well under the limit (`merged`), so a space that shrank is read in fewer partitions."
  [{:keys [partitions next counts cut?] :as paging} {:keys [complete? entries]} limit max-partitions]
  (let [counts (conj counts entries)]
    (cond
      (and (not complete?) (can-double? partitions max-partitions))
      {:partitions (* 2 partitions) :next 0 :counts [] :cut? false :pass-end? true :pass-cut? true}

      (< (inc next) partitions)
      (assoc paging :next (inc next) :counts counts :cut? (or cut? (not complete?)))

      :else
      (let [pass-cut? (or cut? (not complete?))]
        {:partitions (if pass-cut? partitions (merged counts limit))
         :next 0 :counts [] :cut? false :pass-end? true :pass-cut? pass-cut?}))))

(defn sweep!
  "Brings the index a step towards the space: reads at most `pages` partitions of it, `limit` entries each at most,
  folds each read on its own, then prunes the old positions once. Returns the number of datoms written.

  The sweep starts with one partition. A read that reaches `limit` retracts nothing and never regresses a stored
  feature (see `index/fold`); it doubles the partitions for the next pass, so the reads come under the limit and the
  index sees every live entry. A complete read of a partition retracts the stored features of that partition that left
  the space. A pass over all the partitions may take several sweeps, which bounds what a sweep holds and folds by
  `pages` reads, and a sweep never reads a partition twice. The space still copies and walks all its GeoFeature entries
  for each read, as any read does, so a full pass at P partitions costs P such walks. A cut read restarts the pass at
  the new partition count. When the partitions can no longer double within `max-partitions` a cut read stays cut, and
  the agent says so once on the error stream, until a pass reads every partition whole."
  [{:keys [conn features limit history pages max-partitions paging truncated]}]
  (let [now (Instant/now)
        reads (min pages (:partitions @paging))
        fold-part! (fn [{:keys [partitions next]}]
                     (let [read (live-features features limit partitions next)
                           owns? (when (> partitions 1) (fn [id] (= next (index/partition-of id partitions))))
                           tx (index/fold @conn (:features read) now history
                                          {:complete? (:complete? read) :owns? owns? :prune? false})]
                       (when (seq tx) (d/transact! conn tx))
                       [read (count tx)]))
        written (loop [i 0 written 0]
                  (if (= i reads)
                    written
                    (let [before @paging
                          [read n] (fold-part! before)
                          after (next-paging before read limit max-partitions)]
                      (reset! paging (dissoc after :pass-end? :pass-cut?))
                      (when truncated
                        (cond
                          (and (not (:complete? read)) (not (can-double? (:partitions before) max-partitions)) (not @truncated))
                          (do (reset! truncated true)
                              (binding [*out* *err*]
                                (println "geo index: a partition of the space holds" limit "or more entries at"
                                         (:partitions before) "partitions (:max-partitions" (str max-partitions ");")
                                         "features past the read are kept, not retracted, until :limit or :max-partitions covers the space")))
                          (and (:pass-end? after) (not (:pass-cut? after)))
                          (reset! truncated false)))
                      ;; a pass ends at its last partition or when the partitions change; the next sweep starts the next
                      (if (:pass-end? after)
                        (+ written (long n))
                        (recur (inc i) (+ written (long n)))))))
        pruned (index/prune @conn now history)]
    (when (seq pruned) (d/transact! conn pruned))
    (+ written (count pruned))))

(defn start!
  "Starts the index on a system started with `:pdt` and the `features` and `featureQueries` spaces: the database on the
  ref `features-index` of the PDT space `pdt` (or `:ref`, `:pdt-space`), a sweep every `:every` (default 2 s), and the
  agent bound. A sweep reads at most `:pages` partitions of the space (default 4), at most `:limit` entries each
  (default 20,000), and a space larger than one read is split into up to `:max-partitions` (default 1,024; the count is a
  power of two, so the largest power of two not above it) until every read is complete (see `sweep!`). Positions are kept for `:history` (default 24 h). The index answers a question about
  `:features-space` (default `features`) or about no space, and names that space in each answer's `folds`. Returns the
  index; `stop!` ends it."
  [system {:keys [ref pdt-space every limit pages max-partitions history features-space]
           :or {ref "features-index" pdt-space "pdt" every "2s" limit 20000 pages 4 max-partitions 1024
                history index/default-history features-space "features"}}]
  (let [conn (pdt-ds/datascript-conn system pdt-space ref index/schema)
        features (fleet/space system features-space)
        state {:conn conn :features features :limit limit :pages pages :max-partitions max-partitions
               :paging (atom (initial-paging)) :truncated (atom false) :space features-space
               :history (if (instance? Duration history) history (Duration/parse (str history)))}
        ^ScheduledExecutorService timer (Executors/newSingleThreadScheduledExecutor
                                         (reify java.util.concurrent.ThreadFactory
                                           (newThread [_ r] (doto (Thread. ^Runnable r "agentspaces-geo-index") (.setDaemon true)))))
        period (.toMillis ^Duration (core/duration every))]
    (reset! current {:conn conn :space features-space})
    (sweep! state)
    (.scheduleWithFixedDelay timer ^Runnable (fn [] (try (sweep! state) (catch Throwable t (binding [*out* *err*] (println "geo index sweep:" (.getMessage t)))))) period period TimeUnit/MILLISECONDS)
    (assoc state :timer timer :bound (agents/bind! system (->FeatureIndex)))))

(defn stop!
  "Stops the sweep, unbinds the agent, and closes the database."
  [{:keys [^ScheduledExecutorService timer bound conn]}]
  (.shutdownNow timer)
  (agents/unbind! bound)
  (reset! current nil)
  (pdt-ds/close! conn))
