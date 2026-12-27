# About the index

Written for: developers who run a feature index beside their agents.

AgentSpaces is a P2P framework to quickly discover and join P2P networks, where agents, software services, and people share assets, queries, results, and coordinate. The framework helps you build fleets of agents, tie in other software, and coordinate across them with a replicated tuple space, quorum building, and more. Agents post work, claim tasks, publish results, vote on decisions, and recover from each other's failures. There is no broker, no registry, no scheduler, and no server to keep alive. Coordination is peer-to-peer, secured end to end, and replicated across the fleet. AgentSpaces-Geo-Index provides the feature index for maps: an agent that folds a group's features into one shared DataScript database.

How the feature index keeps map features in one shared DataScript database, and how agents ask it questions.

## The database

The index holds one DataScript database on the persistent ref `features-index`, in the PDT space `pdt`. Every member reads the same database. A restarted index reads the head and needs no replay. It stores each feature's JSON with its map keys in sorted order, so a restarted index finds its unchanged features unchanged and rewrites none of them.

- **A feature** is an entity keyed by `:feature/id`. Its other attributes are its kind, label, `at`, its bounds (west, south, east, north), a folded search text (its label, id and property values, lower case, accents removed), and its GeoJSON.
- **A past position** of a point is an entity of its own: `:pos/feature`, `:pos/lon`, `:pos/lat` and `:pos/at`. The index records one each time a point moves. Its `:pos/at` is the feature's `at`, or the sweep's own time when the `at` is later, so a publisher's future `at` cannot keep a position past the history span. The index keeps at most 10,000 positions a feature, dropping the oldest first.

## The sweep

Every `:every` (2 s by default) the agent reads the live GeoFeatures of the space, at most `:limit` entries a read (20,000 by default). An entry that does not decode as a GeoFeature is left out, as every reader leaves it out.

A publisher leases each version of a moving object for a few of its write intervals, so the space often holds several live entries with one id, in no particular order. The index keeps one of them: the entry issued last (by its HLC stamp), or the later `at` when two share a stamp. A newer entry with the same id replaces the older one, as every reader keeps it.

The fold then makes one transaction a read, and writes nothing when nothing changed:
- it upserts each new or changed feature;
- it records each moved point, dropping the oldest past the 10,000 a feature;
- it retracts each feature whose entry left the space.

Once a sweep, after its reads, the index prunes the positions older than `:history` (24 h by default).

## Reading a space larger than one read

A space's reads have no cursor: each returns at most `:limit` entries, in no promised order. So the index splits a large space into partitions by a hash of the feature id, and reads one partition at a time. The space runs the partition test itself, as a field condition of the read's template, so each read stays within the limit. Every version of one feature falls in the same partition.

- **It starts with one partition.** A read that reaches `:limit` may have left entries out. Such a read retracts nothing, and never replaces a stored feature with an older version. The agent then doubles the partitions and starts a new pass.
- **A complete read retracts what left.** When a partition's read comes in under the limit, the index has seen every live entry of the features in that partition. It retracts each stored feature of that partition that the read did not hold.
- **What a sweep holds and folds is bounded.** A sweep reads at most `:pages` partitions (4 by default), so it holds at most `:limit` entries at a time and folds at most `:pages` reads.
- **The space's work is not.** Inside the space, each read still copies and walks every GeoFeature entry to test it, as any read does. A full pass at P partitions costs P such walks, so a very large space costs more per pass the more partitions it needs.
- **A pass takes several sweeps.** At P partitions a pass takes P / `:pages` sweeps, and a feature that left is retracted when its partition's turn comes. A read that is cut while the space grows doubles the partitions and restarts the pass, so a growing space lags by more than one pass until the count settles.
- **A space that shrank is read in fewer partitions.** At the end of a pass, the partitions merge two into one while each merged read would stay under half the limit. The half leaves room to grow, so the count does not swing back and forth.
- **There is a ceiling.** The partition count is always a power of two, and it stops doubling at the largest power of two not above `:max-partitions` (1,024 by default). A partition still cut there stays cut and never completes: its features are kept, not retracted, and the agent says so once on the error stream. It says so again only after a pass has read every partition whole. One feature whose live versions alone reach `:limit` cuts its partition at any count, so keep `:limit` far above the versions a publisher leaves live for one object.

## The question and the answer

`FeatureQuery`, from `agentspaces-a2ui-geo`, asks for:
- an `area` box;
- a `kind`, or a prefix ending in `*`;
- a `text`, whose words must all be in a feature's search text;
- `since` and `until`;
- a `limit` (at most 5,000) and a `cursor`;
- a `trail`, a feature id whose past positions come back;
- a `space`, the space whose features are asked, empty for the one the index folds.

`FeatureQueryResult` carries:
- the page of features, newest first;
- the `total` that matched;
- `next`, the cursor of the next page, empty at the end;
- `positions`, oldest first, the newest 10,000 at most;
- `folds`, the space this index folds (`:features-space`, `features` by default).

A question whose `space` is not empty and is not the space the index folds gets no features, a total of 0, and the index's own space in `folds`. A host that names the space its page binds never draws one space's features as another's.

The two records share only `schemaVersion` and `requestId`. A remote action ties its answer to its question by the fields both share, so the request id alone does it. A blank request id becomes a random one.

The agent's card offers the action `featureindex_FeatureQuery` on the space `featureQueries`. Every peer names the records by `https://badmonkey.ai/agentspaces/a2ui-geo/v1/`: start a peer with `(index/schema-registry)`, or map the package `ai.badmonkey.agentspaces.a2ui.geo` to that namespace in its registry.

## Asking it from a host

A host that fills pages from a large space asks the index for an area box or a time window, filtered by kind. Ask in the background and use an answer a few seconds old, so a page's refresh never waits on a peer. Put the binding's space in the question's `space`, and use an answer only when its `folds` is that space. Read the space itself when there is no index, no answer yet, or a question the index cannot answer: a page should never need the index.
