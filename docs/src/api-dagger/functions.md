```@meta
CurrentModule = Dagger
```

# Dagger Functions
```@index
Pages = ["functions.md"]
```

## Task Functions/Macros
```@docs
@spawn
spawn
```

## Light Task Functions/Macros
```@docs
@light
light_spawn
light_to_dtask
```

## Task Options Functions/Macros
```@docs
with_options
get_options
@option
default_option
```

## Data Management Functions
```@docs
tochunk
mutable
@mutable
@shard
shard
```

## Data Dependencies Functions
```@docs
spawn_datadeps
Dagger.synchronize
Dagger.synchronize_task!
Dagger.synchronize_all!
```

## Scope Functions
```@docs
scope
constrain
```

## Processor Functions
```@docs
execute!
iscompatible
default_enabled
get_processors
get_parent
move
get_tls
set_tls!
```

## Context Functions
```@docs
addprocs!
rmprocs!
```

## Distributed Package Selection Functions
```@docs
set_distributed_package!
```

## DTask Execution Environment Functions

These functions are used within the function called by a `DTask`.

```@docs
in_task
task_processor
```

### Dynamic Scheduler Control Functions

These functions query and control the scheduler remotely.

```@docs
Sch.sch_handle
Sch.add_thunk!
Base.fetch
Base.wait
Sch.exec!
Sch.halt!
Sch.get_dag_ids
```

## Loop Functions
```@docs
dynamic_for
dynamic_for_async
dynamic_reduce
dynamic_reduce_async
local_scope
loop_worker_scopes
```

## Load Balancing Functions
```@docs
rebalance
rebalance_plan
rebalance_loads
owner_rank
```

## MPI Diagnostics

```@docs
elision_stats
reset_elision_stats!
traffic_stats
reset_traffic_stats!
```

## MPI Submission Control

```@docs
elide_foreign_tasks!
elide_task!
skip_tasks!
```

## Collective Functions (SPMD, cooperative under MPI)
```@docs
barrier
bcast
gather
allgather
allgather_tasks
scatter
alltoall
allreduce
reduce_to
```

## MPI Task Graph Functions
```@docs
with_rank_local
per_rank
with_group
per_group
free_group!
with_acceleration
```

## MPI Scheduling Functions
```@docs
mpi_rank_gate!
enable_delegation!
disable_delegation!
delegation_stats
```

## Owner-computes kernel eligibility
```@docs
owner_computes_kernel_safe
```
