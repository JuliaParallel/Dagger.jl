# Guidance for AI agents working on Dagger.jl

## Lessons

1. **Lazy remote-future creation and local completion are one publication protocol.**
   Serialize and `put!` must share a lock so either serialization publishes the
   already completed value/error, or completion fills the installed remote handle.
   Fetch/wait choose the representation that is present, since a remote round trip
   to the origin still has no `LocalFuture`. Test real Distributed RPCs: generic
   `Serialization` deliberately zeroes `Distributed.Future` handles outside a
   cluster serializer, so an `IOBuffer` round trip is not a valid remote-future test.
