# agentspaces-geo-index

**The feature index for AgentSpaces maps.** AgentSpaces is Bad Monkey AI's open-source peer-to-peer coordination framework for AI agents and services, and this agent folds a group's `features` space into a [DataScript](https://github.com/tonsky/datascript) database on a persistent ref, so every member reads the same database and a restarted index needs no replay. It keeps each point's past positions, and it answers a `FeatureQuery` (an area, a kind, a text, a window of time, a page at a time, a feature's trail) as its card's action. It is for groups whose maps hold more features than a page reads, or that want history. A page never needs it: the feed reads the space when no index answers.

## Quick start: index a group's features

**1. Add the dependency** to `deps.edn`:

```clojure
{:deps {ai.badmonkey.agentspaces/agentspaces-geo-index {:mvn/version "0.8.0"}}}
```

**2. Start a peer with the persistent trees, the geo registry, and the two spaces**, then the index:

```clojure
(require '[agentspaces.fleet :as fleet]
         '[agentspaces.geo.index.agent :as index])

(def system (fleet/start {:bind "127.0.0.1:7831"
                          :agents true
                          :pdt {:store {:kind :pack}}
                          :schema-registry (index/schema-registry)
                          :group {:name "harbour" :founding "harbour-v1"
                                  :spaces [{:name "features"} {:name "featureQueries"}]}}))

(def running (index/start! system {:every "2s" :history "PT24H"}))
```

**3. Ask it from any member.** It finds the action on the index's card and writes the question; the answer comes back by its request id:

```clojure
(require '[agentspaces.remote :as remote])
(def action (first (filter #(= "featureindex_FeatureQuery" (:name %)) (remote/actions other-system))))
(remote/invoke! other-system action {:schemaVersion 1 :requestId "q-1" :area [-3.1 53.35 -2.9 53.5]
                                     :kind "track.ship*" :text "" :limit 100 :cursor "" :trail "ship217" :space "features"})
;; => {:requestId "q-1" :features [...] :total 2 :next "" :positions [...] :folds "features"}
```

## What it is

A Clojure library with two namespaces:
- `agentspaces.geo.index` is the pure index over a DataScript database: `fold` and `query`.
- `agentspaces.geo.index.agent` folds the space on a sweep and serves the action. It reads a space larger than one read in partitions, a bounded number a sweep, so the index still holds every live feature.

It builds on `agentspaces-clj`, `agentspaces-datascript` and the records of `agentspaces-a2ui-geo`.

## Add it to your build

The quick start's first step is the whole build. Until the release reaches Clojars, install `agentspaces/` and `agentspaces-a2ui-geo/` with `mvn install`, and `agentspaces-clj/` and `agentspaces-datascript/` with `clojure -T:build install`. [About the index](docs/about.md) describes the database, the sweep and the query, and [Building](docs/building.md) builds from a clone.

## Where to read next

1. **[A database on a ref, in the developer guide](https://badmonkey.ai/agentspaces/developer-guide-large-data.html#data-db)**: the persistent ref this index keeps its database on.
2. **[Maps in the A2UI guide](https://badmonkey.ai/agentspaces/a2ui-guide.html#release-2)**: the features, the feed, and the pages that draw them.
3. **[About the index](docs/about.md)**: the database, the sweep, the question and the answer, history, and how a host asks it.
4. **[agentspaces-a2ui-geo](https://github.com/badmonkeyai/agentspaces-a2ui-geo)**: the GeoFeature and the query records.
5. **[agentspaces-datascript](https://github.com/badmonkeyai/agentspaces-datascript)**: the DataScript database on a persistent ref.
6. **[The AgentSpaces packages map](https://badmonkey.ai/agentspaces/packages.html)**: every open package on one page, by layer and language, with its guides and repository.
7. **[The documents](docs/README.md)**: one topic per document.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
