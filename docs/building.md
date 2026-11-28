# Building

Written for: contributors who build this repository.

```bash
clojure -M:test              # the index over an in-memory database, the paged sweep, and the agent between two peers
clojure -T:build install     # the jar into ~/.m2
node tools/docs-lint.mjs .   # the README's shape and this folder's index
```

The test suite has three namespaces:
- `agentspaces.geo.index-test` folds, moves, retracts and prunes, and queries by area, kind, text, time and page, with a trail.
- `agentspaces.geo.index.paging-test` sweeps a local space larger than one read. With a small `:limit`, the agent splits it into partitions, folds every live feature, retracts the ones that left, writes nothing on later sweeps, and merges partitions as the space shrinks. A cut read keeps the features the index already holds and never regresses one. A sweep makes at most `:pages` reads and reads no partition twice. The partitions never pass `:max-partitions`, and a read still cut there warns once until the space is read whole again.
- `agentspaces.geo.index.agent-test` starts two peers. One publishes GeoFeatures and asks. The other folds them into the database on its ref, and answers a FeatureQuery as a remote action.

Every source file carries the Apache 2.0 header.
