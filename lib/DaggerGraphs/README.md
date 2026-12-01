# DaggerGraphs prototype

DaggerGraphs provides a `Graphs.AbstractGraph` whose graph state and partitions
are held through Dagger chunks and tasks. This package currently declares
compatibility with Dagger 0.18. It is an experimental storage proposal with
unfinished cross-partition and table-conversion paths.

The initial API uses explicit partition sizes. Keep a small graph in one
partition to use the currently implemented edge-mutation path:

```julia
using DaggerGraphs, Graphs

g = DGraph(3; chunksize=3)
@assert nv(g) == 3
@assert add_edge!(g,1,2)
@assert has_edge(g,1,2)
@assert DaggerGraphs.partition_for(g,1) == 1
```

`DGraph{T}` selects the vertex integer type. Default partition sizes are at least
one, including for empty graphs or fewer vertices than processors. Vertex and
edge partition queries throw `BoundsError` for missing vertices; adding an edge
checks that both endpoints exist. Mutable state operations execute on the state
chunk's owner. `freeze!` creates a local immutable snapshot for repeated queries
and enables query caching; it does not provide a distributed mutation protocol.

Cross-partition insertion currently throws an explicit unfinished-path error.
Nonempty `fromtable` metadata conversion also remains unfinished. Pairwise
background-adjacency storage and general asynchronous partition ownership need
further design and validation before this prototype is suitable for large or
multi-node graphs. Existing tests do not establish those unfinished operations.

The internal `AbstractAdjListStorage{T,D}` interface supplies storage iteration,
length, copy and Graphs edge insertion/query hooks. Its docstring describes the
methods used by `AdjList`; it is not a stable external extension contract yet.
