export Thunk, delayed

const ID_COUNTER = Threads.Atomic{Int}(1)
next_id() = Threads.atomic_add!(ID_COUNTER, 1)

const EMPTY_ARGS = Argument[]
const EMPTY_SYNCDEPS = Set{ThunkSyncdep}()
Base.@kwdef mutable struct ThunkSpec
    fargs::Vector{Argument} = EMPTY_ARGS
    id::Int = 0
    cache_ref::Any = nothing
    options::Union{Options, Nothing} = nothing
end
function unset!(spec::ThunkSpec, _)
    spec.fargs = EMPTY_ARGS
    spec.id = 0
    spec.cache_ref = nothing
    spec.options = nothing
end

# Sentinel value marking a sealed (closed) Treiber list. A single shared
# instance `SEALED` is used for pointer-identity comparison.
struct Sealed end
const SEALED = Sealed()

# A node in the lock-free futures Treiber list stored on each `Thunk`.
# Holds one `ThunkFuture` and an atomic link to the next node in the chain.
# N.B. Fields are non-const so drained nodes can be reset and pooled (the
# walks in fill_registered_futures!/schedule_dependents! own their chain
# exclusively after the seal, so recycling there is race-free).
mutable struct FutureNode
    future::Union{ThunkFuture,Nothing}
    @atomic next::Union{FutureNode,Nothing}
end

# A node in the lock-free dependents Treiber list stored on each `Thunk`.
# Holds a strong ref to one downstream `Thunk` and an atomic link to the next node.
mutable struct DepNode
    thunk::Any                      # downstream Thunk (typed Any to break the mutual-ref cycle)
    @atomic next::Union{DepNode,Nothing}
end

const FUTURE_NODE_POOL = LockedObject(Vector{FutureNode}())
const DEP_NODE_POOL = LockedObject(Vector{DepNode}())
const NODE_POOL_CAP = 4096
function take_future_node!(future::ThunkFuture)
    node = @safe_lock_spin1 FUTURE_NODE_POOL pool begin
        isempty(pool) ? nothing : pop!(pool)
    end
    node === nothing && return FutureNode(future, nothing)
    node = node::FutureNode
    node.future = future
    @atomic node.next = nothing
    return node
end
function recycle_future_node!(node::FutureNode)
    node.future = nothing
    @atomic node.next = nothing
    @safe_lock_spin1 FUTURE_NODE_POOL pool begin
        length(pool) < NODE_POOL_CAP && push!(pool, node)
    end
    return
end
function take_dep_node!(@nospecialize(thunk))
    node = @safe_lock_spin1 DEP_NODE_POOL pool begin
        isempty(pool) ? nothing : pop!(pool)
    end
    node === nothing && return DepNode(thunk, nothing)
    node = node::DepNode
    node.thunk = thunk
    @atomic node.next = nothing
    return node
end
function recycle_dep_node!(node::DepNode)
    node.thunk = nothing
    @atomic node.next = nothing
    @safe_lock_spin1 DEP_NODE_POOL pool begin
        length(pool) < NODE_POOL_CAP && push!(pool, node)
    end
    return
end

"""
    Thunk

Wraps a callable object to be run with Dagger. A `Thunk` is typically
created through a call to `delayed` or its macro equivalent `@par`.

## Constructors
```julia
delayed(f; kwargs...)(args...)
@par [option=value]... f(args...)
```

## Examples
```julia
julia> t = delayed(sin)(π)  # creates a Thunk to be computed later
Thunk(sin, (π,))

julia> collect(t)  # computes the result and returns it to the current process
1.2246467991473532e-16
```

## Arguments
- `fargs`: The function and arguments to be called upon execution of the `Thunk`.
- `kwargs`: The properties describing unique behavior of this `Thunk`. Details
for each property are described in the next section.
- `option=value`: The same as passing `kwargs` to `delayed`.

## Options
- `options`: An `Options` struct providing the options for the `Thunk`.
If omitted, options can also be specified by passing key-value pairs as
`kwargs`.
"""
mutable struct Thunk
    inputs::Vector{Argument} # TODO: Use `ImmutableArray` in 1.8
    id::Int
    cache_ref::Any
    options::Union{Options, Nothing} # stores task options
    eager_accessible::Bool
    sch_accessible::Bool
    @atomic finished::Bool         # true once a result (success or error) has been stored
    @atomic errored::Bool          # true if finished with an error result
    @atomic valid::Bool            # true while registered with the scheduler
    @atomic running::Bool          # true while a worker is executing this thunk
    cancel_pending::Bool           # cancellation result queued, guarded by the scheduler lock
    running_on::Union{Processor,Nothing}  # which (gproc) Processor is running this thunk (an OSProc, or e.g. MPIOSProc under MPI)
    @atomic futures_head::Union{FutureNode,Nothing,Sealed}  # Treiber list of waiting futures
    @atomic pending_deps::Int      # count of unresolved upstream dependencies (dataflow counter)
    @atomic dependents_head::Union{DepNode,Nothing,Sealed}  # Treiber list of downstream dependents
    sig::Union{Signature,Nothing}  # memoized signature (valid only once inputs are resolved)
    function Thunk(spec::ThunkSpec)
        return new(spec.fargs, spec.id,
                   spec.cache_ref,
                   spec.options,
                   true, true, false,
                   false, false, false, false, nothing,
                   nothing,
                   0, nothing, nothing)
    end
end

"""
    futures_push!(t::Thunk, future::ThunkFuture) -> Bool

Prepend `future` to the lock-free futures Treiber list on `t`.
Returns `true` if the future was registered, `false` if the list was already
sealed (the thunk finished before the push completed — the caller must then
fulfill `future` directly using the stored result).
"""
function futures_push!(t::Thunk, future::ThunkFuture)
    node = take_future_node!(future)
    while true
        old = @atomic t.futures_head
        if old isa Sealed
            recycle_future_node!(node)
            return false
        end
        @atomic node.next = old::Union{FutureNode,Nothing}
        _, ok = @atomicreplace t.futures_head old => node
        ok && return true
        # CAS lost to another pusher; re-read and retry
    end
end

"""
    futures_seal!(t::Thunk) -> Union{FutureNode,Nothing}

Atomically close the futures list on `t` to further pushes and return the
captured head of the list (a `FutureNode` chain or `nothing` if no futures were
ever registered). Returns `nothing` if the list was already sealed (double-seal
guard — callers should treat this as a no-op).
"""
function futures_seal!(t::Thunk)
    old = @atomicswap t.futures_head = SEALED
    return old isa Sealed ? nothing : old
end

"""
    deps_push!(t::Thunk, dep::Thunk) -> Bool

Prepend `dep` (a downstream dependent) to the lock-free dependents Treiber list on `t`.
Returns `true` if registered, `false` if the list was already sealed (meaning
`t` has already finished — the caller should decrement `dep.pending_deps` and
handle `dep` becoming ready/failed directly).
"""
function deps_push!(t::Thunk, dep::Thunk)
    node = take_dep_node!(dep)
    while true
        old = @atomic t.dependents_head
        if old isa Sealed
            recycle_dep_node!(node)
            return false
        end
        @atomic node.next = old::Union{DepNode,Nothing}
        _, ok = @atomicreplace t.dependents_head old => node
        ok && return true
        # CAS lost to another pusher; re-read and retry
    end
end

"""
    deps_seal!(t::Thunk) -> Union{DepNode,Nothing}

Atomically close the dependents list on `t` to further pushes and return the
captured head of the list (a `DepNode` chain or `nothing` if no dependents were
ever registered). Returns `nothing` if the list was already sealed (double-seal
guard — callers should treat this as a no-op).
"""
function deps_seal!(t::Thunk)
    old = @atomicswap t.dependents_head = SEALED
    return old isa Sealed ? nothing : old
end

# Global pool of recycled Thunks. The recycle point is `Sch.task_delete!`,
# where a Thunk is provably unreachable from every root except the caller's
# frame (see that function for the guard set); `take_pooled_thunk!` is the
# submission-side take. Locked: submitters and finishers are arbitrary tasks.
const THUNK_POOL = LockedObject(Vector{Thunk}())
const THUNK_POOL_CAP = 4096

function take_pooled_thunk!(spec::ThunkSpec)
    t = @safe_lock_spin1 THUNK_POOL pool begin
        isempty(pool) ? nothing : pop!(pool)
    end
    t === nothing && return Thunk(spec)
    t = t::Thunk
    # Reinitialize exactly as the inner constructor does
    t.inputs = spec.fargs
    t.id = spec.id
    t.cache_ref = spec.cache_ref
    t.options = spec.options
    t.eager_accessible = true
    t.sch_accessible = true
    @atomic t.finished = false
    @atomic t.errored = false
    @atomic t.valid = false
    @atomic t.running = false
    t.cancel_pending = false
    t.running_on = nothing
    @atomic t.futures_head = nothing
    @atomic t.pending_deps = 0
    @atomic t.dependents_head = nothing
    t.sig = nothing
    return t
end

function recycle_thunk!(t::Thunk)
    # Strip references so a pooled Thunk pins nothing, and zero the id so any
    # stale WeakThunk (which validates the id) resolves to `nothing` instead
    # of a recycled task. The Treiber heads stay SEALED while pooled so a
    # racing late push observes a closed list.
    t.inputs = EMPTY_ARGS
    t.id = 0
    t.cache_ref = nothing
    opts = t.options
    opts === nothing || recycle_options!(opts)
    t.options = nothing
    t.running_on = nothing
    t.sig = nothing
    @atomic t.futures_head = SEALED
    @atomic t.dependents_head = SEALED
    @safe_lock_spin1 THUNK_POOL pool begin
        length(pool) < THUNK_POOL_CAP && push!(pool, t)
    end
    return
end

function Thunk(f, xs...;
               syncdeps=nothing,
               id::Int=next_id(),
               cache_ref=nothing,
               options=nothing,
               propagates=(),
               kwargs...
              )

    spec = ThunkSpec()
    if !(f isa Argument)
        f = Argument(ArgPosition(true, 0, :NULL), f)
    end
    spec.fargs = Vector{Argument}(undef, length(xs)+1)
    spec.fargs[1] = f
    for idx in 1:length(xs)
        x = xs[idx]
        if x isa Argument
            spec.fargs[idx+1] = x
        else
            @assert x isa Pair "Invalid Thunk argument: $x"
            spec.fargs[idx+1] = Argument(something(x.first, idx), x.second)
        end
    end
    if options === nothing
        options = Options()
    end
    spec.options = options::Options
    if options.syncdeps === nothing
        options.syncdeps = Set{ThunkSyncdep}()
    end
    syncdeps_set = options.syncdeps
    for idx in 2:length(spec.fargs)
        x = value(spec.fargs[idx])
        if istask(x)
            push!(syncdeps_set, ThunkSyncdep(x))
        end
    end
    if syncdeps !== nothing
        for dep in syncdeps
            push!(syncdeps_set, ThunkSyncdep(dep))
        end
    end
    spec.id = id
    if kwargs !== nothing
        options_merge!(options, (;kwargs...))
    end
    if haskey(kwargs, :cache)
        @warn "The cache argument is deprecated, as it is now always true" maxlog=1
    end
    spec.cache_ref = cache_ref
    return Thunk(spec)
end
Serialization.serialize(io::AbstractSerializer, t::Thunk) =
    throw(ArgumentError("Cannot serialize a Thunk"))
function Base.getproperty(thunk::Thunk, field::Symbol)
    if field == :f
        return unwrap_weak_checked(value(first(thunk.inputs)))
    else
        return getfield(thunk, field)
    end
end
Base.convert(::Type{ThunkSyncdep}, thunk::Thunk) =
    ThunkSyncdep(nothing, thunk)

is_task_or_chunk(x) = istask(x)

function args_kwargs_to_arguments(f, args, kwargs)
    @nospecialize f args kwargs
    args_kwargs = Argument[]
    push!(args_kwargs, Argument(ArgPosition(true, 0, :NULL), f))
    for idx in 1:length(args)
        arg = args[idx]
        push!(args_kwargs, Argument(idx, arg))
    end
    for (kw, value) in kwargs
        push!(args_kwargs, Argument(kw, value))
    end
    return args_kwargs
end
function args_kwargs_to_typedarguments(f, args::Tuple, kwargs)
    # N.B. Val-based ntuple: `length` of concrete tuples constant-folds, so the
    # per-element getindex stays statically typed instead of boxing each
    # heterogeneous element through a runtime-length ntuple
    nargs = Val(1 + length(args) + length(kwargs))
    return ntuple(nargs) do idx
        if idx == 1
            return TypedArgument(ArgPosition(true, 0, :NULL), f)
        elseif idx in 2:(1+length(args))
            arg = args[idx-1]
            return TypedArgument(idx, arg)
        else
            kw = keys(kwargs)[idx-length(args)-1]
            value = kwargs[idx-length(args)-1]
            return TypedArgument(kw, value)
        end
    end
end

"""
    delayed(f, options=Options())(args...; kwargs...) -> Thunk
    delayed(f; options...)(args...; kwargs...) -> Thunk

Creates a [`Thunk`](@ref) object which can be executed later, which will call
`f` with `args` and `kwargs`. `options` controls various properties of the
resulting `Thunk`.
"""
function _delayed(f, options::Options)
    (args...; kwargs...) -> Thunk(args_kwargs_to_arguments(f, args, kwargs)...; options)
end
function delayed(f, options::Options)
    @warn "`delayed` is deprecated. Use `Dagger.@spawn` or `Dagger.spawn` instead." maxlog=1
    return _delayed(f, options)
end
function delayed(f; options=nothing, kwargs...)
    if options !== nothing
        options = options::Options
    else
        options = Options()
    end
    options_merge!(options, kwargs; override=true)
    return delayed(f, options)
end

"A weak reference to a `Thunk`."
struct WeakThunk
    x::WeakRef
    # The referent's id at wrap time: with Thunk pooling, a stale WeakThunk
    # could otherwise resolve to a *recycled* Thunk now representing a
    # different task (silent corruption). Pool reset zeroes `thunk.id` and
    # reuse assigns a fresh id, so the compare turns any stale reference into
    # a loud `nothing`/assertion instead.
    id::Int
    WeakThunk(t::Thunk) = new(WeakRef(t), t.id)
end
istask(::WeakThunk) = true
task_id(t::WeakThunk) = task_id(unwrap_weak_checked(t))
function unwrap_weak(t::WeakThunk)
    v = t.x.value
    (v isa Thunk && v.id == t.id) || return nothing
    return v
end
unwrap_weak(t) = t
function unwrap_weak_checked(t)
    t_val = unwrap_weak(t)
    @assert !isweak(t) || t_val !== nothing
    return t_val
end
wrap_weak(t::Thunk) = WeakThunk(t)
wrap_weak(t::WeakThunk) = t
wrap_weak(t) = t
isweak(t::WeakThunk) = true
isweak(t::Thunk) = false
isweak(t) = false
Base.show(io::IO, t::WeakThunk) = (print(io, "~"); Base.show(io, t.x.value))
Base.convert(::Type{WeakThunk}, t::Thunk) = WeakThunk(t)
chunktype(t::WeakThunk) = chunktype(unwrap_weak_checked(t))
# Use options.return_type when set (e.g. from mpi_propagate_chunk_types! or eager_metadata)
# so that Thunk arguments propagate type to downstream eager_metadata/execute!
function chunktype(t::Thunk)
    if t.options !== nothing && t.options.return_type !== nothing && isconcretetype(t.options.return_type)
        return t.options.return_type
    end
    # Fall back to `Any` (unknown result type) rather than `typeof(t)`: a
    # `Thunk` is an internal placeholder for a not-yet-computed result, never
    # the actual value type, so reporting `Thunk` as the chunk type would
    # mislabel a downstream task's argument signature.
    return Any
end
Base.convert(::Type{ThunkSyncdep}, t::WeakThunk) = ThunkSyncdep(nothing, t)
ThunkSyncdep(t::WeakThunk) = ThunkSyncdep(nothing, t)

"A summary of the data contained in a Thunk, which can be safely serialized."
struct ThunkSummary
    id::Int
    inputs::Vector{Argument}
end
inputs(t::ThunkSummary) = t.inputs
Base.show(io::IO, t::ThunkSummary) = show_thunk(io, t)
function Base.convert(::Type{ThunkSummary}, t::Thunk)
    args = map(copy, t.inputs)
    for arg in args
        if istask(value(arg))
            arg.value = convert(ThunkSummary, value(arg))
        end
    end
    return ThunkSummary(t.id, args)
end
function Base.convert(::Type{ThunkSummary}, t::WeakThunk)
    t = unwrap_weak(t)
    if t !== nothing
        t = convert(ThunkSummary, t)
    end
    return t
end

struct DTaskFailedException{E<:Exception} <: Exception
    thunk::ThunkSummary
    origin::ThunkSummary
    ex::E
end
DTaskFailedException(thunk, origin, ex::E) where E =
    DTaskFailedException{E}(convert(ThunkSummary, thunk),
                            convert(ThunkSummary, origin),
                            ex)
@deprecate ThunkFailedException DTaskFailedException
function Base.showerror(io::IO, ex::DTaskFailedException)
    t = ex.thunk

    # Find root-cause thunk
    last_tfex = ex
    failed_tasks = Union{ThunkSummary,Nothing}[]
    while last_tfex.ex isa DTaskFailedException
        push!(failed_tasks, last_tfex.thunk)
        last_tfex = last_tfex.ex
    end
    o = last_tfex.origin
    root_ex = last_tfex.ex

    function thunk_string(t)
        Tinputs = Any[]
        for input in @view t.inputs[2:end]
            x = value(input)
            if istask(x)
                push!(Tinputs, "DTask(id=$(x.id))")
            else
                push!(Tinputs, x)
            end
        end
        f = value(t.inputs[1])
        t_sig = if length(Tinputs) <= 4
            "$(f)($(join(Tinputs, ", ")))"
        else
            "$(f)($(length(Tinputs)) inputs...)"
        end
        return "DTask(id=$(t.id), $t_sig)"
    end
    t_str = thunk_string(t)
    o_str = thunk_string(o)
    println(io, "DTaskFailedException:")
    println(io, "  Root Exception Type: $(typeof(Sch.unwrap_nested_exception(root_ex)))")
    println(io, "  Root Exception:")
    Base.showerror(io, root_ex); println(io)
    if t.id !== o.id
        println(io, "  Root Task:  $o_str")
        if length(failed_tasks) <= 4
            for i in failed_tasks
                i_str = thunk_string(i)
                println(io, "  Inner Task: $i_str")
            end
        else
            println(io, " ...")
            println(io, "  $(length(failed_tasks)) Inner Tasks...")
            println(io, " ...")
        end
    end
    print(io, "  This Task:  $t_str")
end

"""
    @par [opts] f(args...; kwargs...) -> Thunk

Convenience macro to call `Dagger.delayed` on `f` with arguments `args` and
keyword arguments `kwargs`. May also be called with a series of assignments
like so:

```julia
x = @par begin
    a = f(1,2)
    b = g(a,3)
    h(a,b)
end
```

`x` will hold the Thunk representing `h(a,b)`; additionally, `a` and `b`
will be defined in the same local scope and will be equally accessible
for later calls.

Options to the `Thunk` can be set as `opts` with namedtuple syntax, e.g.
`single=1`. Multiple options may be provided, and will be applied to all
generated thunks.
"""
macro par(exs...)
    opts = exs[1:end-1]
    ex = exs[end]
    return esc(_par(__module__, ex; lazy=true, opts=opts))
end

"""
    Dagger.@spawn [option=value]... f(args...; kwargs...) -> DTask

Spawns a Dagger `DTask` that will call `f(args...; kwargs...)`. This `DTask` is like a Julia `Task`, and has many similarities:
- The `DTask` can be `wait`'d on and `fetch`'d from to see its final result
- By default, the `DTask` will be automatically run on the first available compute resource
- If all dependencies are satisfied, the `DTask` will be run as soon as possible
- The `DTask` may be run in parallel with other `DTask`s, and the scheduler will automatically manage dependencies
- If a `DTask` throws an exception, it will be propagated to any calls to `fetch`, but not to calls to `wait`

However, the `DTask` also has many key differences from a `Task`:
- The `DTask` may run on any thread of any Julia process, and even on a remote machine, in your cluster (see `Distributed.addprocs`)
- The `DTask` might automatically utilize GPUs or other accelerators, if available
- If arguments to a `DTask` are also `DTask`s, then the scheduler will execute those arguments' `DTask`s first, before running the "downstream" task
- If an argument to a `DTask` `t2` is a `DTask` `t1`, then the *result* of `t1` (gotten via `fetch(t1)`) will be passed to `t2` (no need for `t2` to call `fetch`!)
- `DTask`s are generally expected to be defined "functionally", meaning that they should not mutate global state, mutate their arguments, or have side effects
- `DTask`s are function call-focused, meaning that `Dagger.@spawn` expects a single function call, and not a block of code
- All `DTask` arguments are expected to be safe to serialize and send to other Julia processes; if not, use the `scope` option or `Dagger.@mutable` to control execution location

Options to the `DTask` can be set before the call to `f` with key-value syntax, e.g.
`Dagger.@spawn myopt=2 do_something(1, 3.0)`, which would set the option
`myopt` to `2` for this task. Multiple options may be provided, which are
specified like `Dagger.@spawn myopt=2 otheropt=4 do_something(1, 3.0)`.

These options control a variety of properties of the resulting `DTask`:
- `scope`: The execution "scope" of the task, which determines where the task will run. By default, the task will run on the first available compute resource. If you have multiple compute resources, you can specify a scope to run the task on a specific resource. For example, `Dagger.@spawn scope=Dagger.scope(worker=2) do_something(1, 3.0)` would run `do_something(1, 3.0)` on worker 2.
- `meta`: If `true`, instead of the scheduler automatically fetching values from other tasks, the raw `Chunk` objects will be passed to `f`. Useful for doing manual fetching or manipulation of `Chunk` references. Non-`Chunk` arguments are still passed as-is.

Other options exist; see `Dagger.Options` for the full list.

This macro is a semi-thin wrapper around `Dagger.spawn` - it creates a call to
`Dagger.spawn` on `f` with arguments `args` and keyword arguments `kwargs`, and
also passes along any options in an `Options` struct. For example,
`Dagger.@spawn myopt=2 do_something(1, 3.0)` would essentially become
`Dagger.spawn(do_something, Dagger.Options(;myopt=2), 1, 3.0)`.
"""
macro spawn(exs...)
    opts = exs[1:end-1]
    ex = exs[end]
    return esc(_par(__module__, ex; lazy=false, opts=opts))
end

struct ExpandedBroadcast{F} end
(eb::ExpandedBroadcast{F})(args...) where F =
    Base.materialize(Base.broadcasted(F, args...))
replace_broadcast(ex) = ex
function replace_broadcast(fn::Symbol)
    if startswith(string(fn), '.')
        return :($ExpandedBroadcast{$(Symbol(string(fn)[2:end]))}())
    end
    return fn
end

to_namedtuple(;kwargs...) = (;kwargs...)

function _par(mod, ex::Expr; lazy=true, recur=true, opts=())
    f = nothing
    bf = nothing
    body = nothing
    arg1 = nothing
    arg2 = nothing
    value = nothing
    if recur && @capture(ex, f_(allargs__)) ||
                @capture(ex, f_(allargs__) do cargs_ body_ end) ||
                @capture(ex, allargs__->body_) ||
                @capture(ex, arg1_[allargs__]) ||
                @capture(ex, arg1_[allargs__] = value_) ||
                @capture(ex, arg1_.arg2_) ||
                @capture(ex, (;allargs__)) ||
                @capture(ex, bf_.(allargs__))
        if bf !== nothing
            f = ExpandedBroadcast{mod.eval(bf)}()
        end
        f = replace_broadcast(f)
        if arg1 !== nothing
            if arg2 !== nothing
                # Getproperty (A.B)
                f = Base.getproperty
                allargs = Any[arg1, QuoteNode(arg2)]
            elseif value !== nothing
                # setindex! (A[2,3] = 4)
                f = _setindex!_return_value
                pushfirst!(allargs, value)
                pushfirst!(allargs, arg1)
            else
                # getindex (A[2,3])
                f = Base.getindex
                pushfirst!(allargs, arg1)
            end
        end
        if f === nothing && body === nothing
            # NamedTuple ((;a=1, b=2))
            f = to_namedtuple
        end
        args = filter(arg->!Meta.isexpr(arg, :parameters), allargs)
        kwargs = filter(arg->Meta.isexpr(arg, :parameters), allargs)
        if !Base.isempty(kwargs)
            kwargs = only(kwargs).args
        end
        if body !== nothing
            if f !== nothing
                f = quote
                    ($(args...); $(kwargs...))->$f($(args...); $(kwargs...)) do $cargs
                        $body
                    end
                end
            else
                f = quote
                    ($(args...); $(kwargs...))->begin
                        $body
                    end
                end
            end
        end
        if lazy
            return :(Dagger.delayed($f, $Options(;$(opts...)))($(args...); $(kwargs...)))
        else
            sync_var = Base.sync_varname
            @gensym result
            return quote
                let
                    $result = if $get_task_typed()
                        # N.B. `*_macro` entry points skip the defensive
                        # `Options` copy: the `Options` below is freshly built
                        # (or taken from the pool) here and cannot be aliased
                        # by the user.
                        $typed_spawn_macro($f, $take_options!(;$(opts...)), $(args...); $(kwargs...))
                    else
                        $spawn_macro($f, $take_options!(;$(opts...)), $(args...); $(kwargs...))
                    end
                    if $(Expr(:islocal, sync_var))
                        put!($sync_var, schedule(Task(()->fetch($result; raw=true))))
                    end
                    $result
                end
            end
        end
    elseif lazy
        # Recurse into the expression
        return Expr(ex.head, _par_inner.(Ref(mod), ex.args, lazy=lazy, recur=recur, opts=opts)...)
    else
        throw(ArgumentError("Invalid Dagger task expression: $ex"))
    end
end
_par(mod, ex; kwargs...) = throw(ArgumentError("Invalid Dagger task expression: $ex"))

_par_inner(mod, ex; kwargs...) = ex
_par_inner(mod, ex::Expr; kwargs...) = _par(mod, ex; kwargs...)

function _setindex!_return_value(A, value, idxs...)
    setindex!(A, value, idxs...)
    return value
end

const TASK_TYPED = ScopedValue{Bool}(true)
get_task_typed() = TASK_TYPED[]

"""
    Dagger.spawn(f, args...; kwargs...) -> DTask

Spawns a `DTask` that will call `f(args...; kwargs...)`. Also supports passing a
`Dagger.Options` struct as the first argument to set task options. See
`Dagger.@spawn` for more details on `DTask`s.
"""
function spawn(f, args...; kwargs...)
    @nospecialize f args kwargs

    # Merge all passed options
    if length(args) >= 1 && first(args) isa Options
        # N.B. Make a defensive copy in case user aliases Options struct
        task_options = copy(first(args)::Options)
        args = args[2:end]
    else
        task_options = Options()
    end

    return _spawn_owned(f, task_options, args, kwargs)
end
"""
    typed_spawn(f, [options::Options], args...; kwargs...) -> DTask

Submit a task with typed argument storage, with the same options and dependency
semantics as [`spawn`](@ref). Unlike `@spawn`, this entry point keeps typed
submission for calls with more than eight positional arguments. It may incur
additional compilation for each new argument tuple type.
"""
function typed_spawn(f, args...; kwargs...)
    # Merge all passed options
    if length(args) >= 1 && first(args) isa Options
        # N.B. Make a defensive copy in case user aliases Options struct
        task_options = copy(first(args)::Options)
        args = args[2:end]
    else
        task_options = Options()
    end

    return _typed_spawn_owned(f, task_options, args, kwargs)
end

# Internal entry points taking ownership of `task_options`.
#
# `@spawn`'s expansion constructs a fresh `Options(; ...)` for every call, which
# is provably unaliased, so the defensive `copy` that `spawn`/`typed_spawn` must
# perform for user-supplied `Options` is pure overhead there. The macro therefore
# routes through these instead; `Dagger.spawn`/`Dagger.typed_spawn` (which may be
# handed an `Options` the caller keeps a reference to) still copy first.
function _spawn_owned(f, task_options::Options, args::Tuple, kwargs)
    @nospecialize f args kwargs
    # Process the args and kwargs into Argument form
    args_kwargs = args_kwargs_to_arguments(f, args, kwargs)
    return _spawn(args_kwargs, task_options)
end
function _typed_spawn_owned(f, task_options::Options, args::Tuple, kwargs)
    # Process the args and kwargs into Tuple of TypedArgument form
    args_kwargs = args_kwargs_to_typedarguments(f, args, kwargs)
    return _spawn(args_kwargs, task_options)
end
function spawn_macro(f, task_options::Options, args...; kwargs...)
    # N.B. `@nospecialize` as in `spawn`, which this replaces on the macro path
    @nospecialize f args kwargs
    return _spawn_owned(f, task_options, args, kwargs)
end
# A task with many arguments (above all a variable-length splat, `f(parts...)`) takes the untyped path. The typed path compiles `_eager_launch!`, `_spawn` and
# `_typed_spawn_owned` anew for every distinct tuple of argument types: 80-140 ms for each NEW number of arguments (laptop; ~10x less untyped), seen as a 0.23 s
# stall of a rank in the first step that needed a longer merge (Barnes-Hut, Otus). Steady state is the same for both paths (11-14 us per task up to 9 arguments).
# `Val(length(args) > N)` is a compile-time constant, so inference follows only the branch that is taken.
# N = 8 and not lower on purpose: with N = 2 the Datadeps Cholesky with 16 x 16 tiles (5984 tasks, the kernels vanish) was 10-20 % slower (min 0.060 / 0.067 s against 0.053 / 0.055 s), because
# the typed path does help a task with 4-7 arguments in steady state. A call whose number of arguments varies at run time (a splat of a data-dependent length) chooses the untyped path itself:
#     using Base.ScopedValues: @with
#     @with Dagger.TASK_TYPED => false  Dagger.@spawn merge(parts...)      # 8-12 ms for each new length instead of 55-140 ms
const TYPED_SPAWN_MAX_ARGS = 8
typed_spawn_macro(f, task_options::Options, args...; kwargs...) =
    _typed_spawn_branch(Val(length(args) > TYPED_SPAWN_MAX_ARGS), f, task_options, args, kwargs)
_typed_spawn_branch(::Val{false}, f, task_options::Options, args::Tuple, kwargs) =
    _typed_spawn_owned(f, task_options, args, kwargs)
function _typed_spawn_branch(::Val{true}, f, task_options::Options, args::Tuple, kwargs)
    @nospecialize f args kwargs
    return _spawn_owned(f, task_options, args, kwargs)
end
# One dispatch onto the concrete `NamedTuple` type: `scoped_options` is only known as `NamedTuple`
# here, so asserting the type of its `keys` inline (`::NTuple{N,Symbol} where N`) was a runtime
# subtype query on every spawn made under `with_options`.
_append_option_names!(propagates::Vector{Symbol}, scoped_options::NamedTuple) =
    append!(propagates, keys(scoped_options))
function _spawn(args_kwargs, task_options)
    @nospecialize args_kwargs
    # Get all scoped options and determine which propagate beyond this task
    scoped_options = get_options()::NamedTuple
    # N.B. With no scoped options there is nothing to propagate, and a
    # `propagates` of `nothing` is observably identical to an empty
    # `Symbol[]` (see `get_propagated_options`, which returns an empty
    # `NamedTuple` for both, and `maybe_default!(:propagates)`, whose default is
    # `nothing`). So skip building the vector entirely in that (very common)
    # case; `propagates === nothing` below means "nothing to add".
    # N.B. The vector built here is mutated below (`append!`, `filter!`,
    # `unique!`) and then handed to `task_options`, so it must be one we own.
    # `scoped_options.propagates` belongs to the caller's `with_options` block
    # and is shared by every task spawned under it, so it is copied, never
    # aliased: aliasing it would make each spawn permanently append that
    # spawn's option names to the user's own vector (and delete `:task_queue`
    # from it), racily so when several tasks are spawned concurrently under
    # one `with_options(propagates=[...])`.
    propagates = if haskey(scoped_options, :propagates)
        if scoped_options.propagates isa Tuple
            Symbol[scoped_options.propagates...]
        else
            copy(scoped_options.propagates::Vector{Symbol})
        end
    elseif isempty(scoped_options)
        nothing
    else
        Symbol[]
    end
    if propagates !== nothing
        _append_option_names!(propagates, scoped_options)
    end

    # N.B. Merges into task_options
    options_merge!(task_options, scoped_options; override=false)

    # Capture the spawning context's acceleration so the scheduler restricts
    # processor selection appropriately (e.g. MPI-only procs under MPI)
    if task_options.acceleration === nothing
        task_options.acceleration = current_acceleration()
    end

    # Get task queue, and don't let it propagate
    task_queue = get(scoped_options, :task_queue, DefaultTaskQueue())::AbstractTaskQueue
    if propagates !== nothing
        filter!(prop -> prop != :task_queue, propagates)
        if task_options.propagates !== nothing
            # N.B. Merge into our own vector rather than into
            # `task_options.propagates`, which may be a vector the caller
            # passed to `@spawn`/`spawn` and still holds a reference to.
            append!(propagates, task_options.propagates)
        end
        task_options.propagates = unique!(propagates)
    elseif task_options.propagates !== nothing
        # Same reason: `unique!` would otherwise rewrite the caller's vector.
        task_options.propagates = unique(task_options.propagates)
    end

    # Construct task spec and handle
    spec = DTaskSpec(args_kwargs, task_options)
    maybe_add_interop_deps!(task_queue, spec)
    task = eager_spawn(spec)

    # Enqueue the task into the task queue
    enqueue!(task_queue, DTaskPair(spec, task))

    return task
end

# this gives a ~30x speedup in hashing
Base.hash(x::Thunk, h::UInt) = hash(x.id, hash(h, 0x7ad3bac49089a05f % UInt))
Base.isequal(x::Thunk, y::Thunk) = x.id==y.id

function show_thunk(io::IO, t)
    lvl = get(io, :lazy_level, 0)
    f = value(first(t.inputs))
    f = if f isa Chunk
        Tf = f.chunktype
        if isdefined(Tf, :instance)
            Tf.instance
        else
            "instance of $Tf"
        end
    else
        f
    end
    print(io, "Thunk[$(t.id)]($f, ")
    if lvl > 0
        t_inputs = Any[]
        for arg in inputs(t)[2:end]
            input = value(arg)
            if ispositional(arg)
                push!(t_inputs, input)
            else
                push!(t_inputs, pos_kw(arg) => input)
            end
        end
        show(IOContext(io, :lazy_level => lvl-1), t_inputs)
    else
        print(io, "...")
    end
    print(io, ")")
end
function Base.show(io::IO, t::Thunk)
    lazy_level = parse(Int, get(ENV, "JULIA_DAGGER_SHOW_THUNK_VERBOSITY", "0"))
    if lazy_level == 0
        show_thunk(io, t)
    else
        show_thunk(IOContext(io, :lazy_level => lazy_level), t)
    end
end
Base.summary(t::Thunk) = repr(t)

inputs(x::Thunk) = x.inputs
inputs(x) = ()

istask(x::Thunk) = true
task_id(x::Thunk) = x.id
istask(x) = false
