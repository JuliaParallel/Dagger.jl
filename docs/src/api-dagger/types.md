```@meta
CurrentModule = Dagger
```

# Dagger Types
```@index
Pages = ["types.md"]
```

## Task Types
```@docs
Thunk
DTask
```

## Task Options Types
```@docs
Options
Sch.ThunkOptions
Sch.SchedulerOptions
```

## Data Management Types
```@docs
Chunk
Shard
```

## Data Dependencies Types
```@docs
In
Out
InOut
Deps
RoundRobinScheduler
RandomScheduler
```

## Processor Types
```@docs
Processor
OSProc
ThreadProc
```

## Scope Types
```@docs
AnyScope
NodeScope
ProcessScope
ProcessorTypeScope
TaintScope
UnionScope
ExactScope
```

## Context Types
```@docs
Context
```

## Array Types
```@docs
DArray
Blocks
ArrayDomain
UnitDomain
```

## Logging Event Types
```@docs
Events.BytesAllocd
Events.ProcessorSaturation
Events.WorkerSaturation
```
