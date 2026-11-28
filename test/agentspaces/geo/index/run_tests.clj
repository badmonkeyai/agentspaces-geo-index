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

(ns agentspaces.geo.index.run-tests
  "Runs the suite and exits nonzero on failure: `clojure -M:test`."
  (:require [clojure.test :as t]
            [agentspaces.geo.index-test]
            [agentspaces.geo.index.agent-test]
            [agentspaces.geo.index.paging-test]))

(defn -main [& _]
  (let [result (t/run-tests 'agentspaces.geo.index-test 'agentspaces.geo.index.agent-test 'agentspaces.geo.index.paging-test)]
    (shutdown-agents)
    (System/exit (if (zero? (+ (:fail result) (:error result))) 0 1))))
