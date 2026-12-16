# Task options

"""
    ArgumentAccess

How a task accesses one of its arguments, as resolved by Datadeps. Datadeps
records these into a task's `arg_accesses` option when it forwards the task to
the queue below it, but only while `RECORD_ARG_ACCESSES` is set (it
costs an allocation per task, and nothing else needs it). This lets a queue that
sits *below* a Datadeps region -- such as the autodiff queue in `EnzymeExt` --
see which arguments a task reads and writes even though Datadeps has already
stripped the `In`/`Out`/`InOut`/`Deps` wrappers and relocated the data.

Fields:
- `pos`: the argument's position: an `Int` for positional arguments, or the
  keyword's `Symbol`.
- `readdep`, `writedep`: whether the task reads and/or writes the argument.
  Arguments Datadeps does not track (e.g. scalars) are reported as read-only.
- `alias`: the *logical* identity Datadeps tracks the argument by (e.g. the
  `Chunk` behind a `DTask`), as opposed to the possibly relocated copy that is
  actually passed to the task. Stable across Datadeps regions.
"""
struct ArgumentAccess
    pos::Union{Int,Symbol}
    readdep::Bool
    writedep::Bool
    alias::Any
end

"""
    RECORD_ARG_ACCESSES::ScopedValue{Bool}

When `true`, a consumer is recording the task graph (`EnzymeExt.spawn_enzyme`
sets it for its forward pass). Datadeps then stamps every task it forwards with
its resolved per-argument accesses (the `arg_accesses` option, see
`ArgumentAccess`), and operations that would otherwise finish on the host after
fetching a result (`norm`, `mean`, `var`, `std`) finish in a task instead, so the
recording sees the whole computation (`recording_tasks`). Off by default.
"""
const RECORD_ARG_ACCESSES = ScopedValue{Bool}(false)

# Whether the task graph is being recorded (see `RECORD_ARG_ACCESSES`).
# Recording needs every step of a computation to run in a task; everything else
# keeps the cheaper host finish.
recording_tasks() = RECORD_ARG_ACCESSES[]

"""
    arg_access(options::Options, pos) -> Union{ArgumentAccess,Nothing}

The recorded access for the argument at `pos` (an `ArgPosition`, `Int`, or
`Symbol`), or `nothing` if none was recorded.
"""
function arg_access end

"""
    Options

Stores per-task options to be passed to the scheduler.

# Arguments
- `propagates::Vector{Symbol}`: The set of option names that will be propagated by this task to tasks that it spawns.
- `processor::Processor`: The processor associated with this task's function. Generally ignored by the scheduler.
- `compute_scope::AbstractScope`: The execution scope of the task, which determines where the task can be scheduled and executed. `scope` is another name for this option.
- `result_scope::AbstractScope`: The data scope of the task's result, which determines where the task's result can be accessed from.
- `exec_scope::AbstractScope`: The execution scope of the task, which determines where the task can be scheduled and executed. Can be set to avoid computing the scope in the scheduler, when known.
- `single::Int=0`: (Deprecated) Force task onto worker with specified id. `0` disables this option.
- `proclist=nothing`: (Deprecated) Force task to use one or more processors that are instances/subtypes of a contained type. Alternatively, a function can be supplied, and the function will be called with a processor as the sole argument and should return a `Bool` result to indicate whether or not to use the given processor. `nothing` enables all default processors.
- `get_result::Bool=false`: Whether the worker should store the result directly (`true`) or as a `Chunk` (`false`)
- `meta::Bool=false`: When `true`, values are not `move`d, and are passed directly as `Chunk`, if they are not immediate values
- `syncdeps::Set{Any}`: Contains any additional tasks to synchronize with
- `time_util::Dict{Type,Any}`: Indicates the maximum expected time utilization for this task. Each keypair maps a processor type to the utilization, where the value can be a real (approximately the number of nanoseconds taken), or `MaxUtilization()` (utilizes all processors of this type). By default, the scheduler assumes that this task only uses one processor.
- `alloc_util::Dict{Type,UInt64}`: Indicates the maximum expected memory utilization for this task. Each keypair maps a processor type to the utilization, where the value is an integer representing approximately the maximum number of bytes allocated at any one time.
- `occupancy::Dict{Type,Real}`: Indicates the maximum expected processor occupancy for this task. Each keypair maps a processor type to the utilization, where the value can be a real between 0 and 1 (the occupancy ratio, where 1 is full occupancy). By default, the scheduler assumes that this task has full occupancy.
- `checkpoint=nothing`: If not `nothing`, uses the provided function to save the result of the task to persistent storage, for later retrieval by `restore`.
- `restore=nothing`: If not `nothing`, uses the provided function to return the (cached) result of this task, were it to execute.  If this returns a `Chunk`, this task will be skipped, and its result will be set to the `Chunk`.  If `nothing` is returned, restoring is skipped, and the task will execute as usual. If this function throws an error, restoring will be skipped, and the error will be displayed.
- `storage::Union{Chunk,Nothing}=nothing`: If not `nothing`, references a `MemPool.StorageDevice` which will be passed to `MemPool.poolset` internally when constructing `Chunk`s (such as when constructing the return value). The device must support `MemPool.CPURAMResource`. When `nothing`, uses `MemPool.GLOBAL_DEVICE[]`.
- `storage_root_tag::Any=nothing`: If not `nothing`, specifies the MemPool storage leaf tag to associate with the task's result. This tag can be used by MemPool's storage devices to manipulate their behavior, such as the file name used to store data on disk."
- `storage_leaf_tag::Union{MemPool.Tag,Nothing}=nothing`: If not `nothing`, specifies the MemPool storage leaf tag to associate with the task's result. This tag can be used by MemPool's storage devices to manipulate their behavior, such as the file name used to store data on disk."
- `storage_retain::Union{Bool,Nothing}=nothing`: The value of `retain` to pass to `MemPool.poolset` when constructing the result `Chunk`. `nothing` defaults to `false`.
- `name::Union{String,Nothing}=nothing`: If not `nothing`, annotates the task with a name for logging purposes.
- `tag::Union{UInt32,Nothing}=nothing`: (Datadeps/MPI) MPI message tag for this task; assigned automatically if `nothing`.
- `stream_input_buffer_amount::Union{Int,Nothing}=nothing`: (Streaming only) Specifies the amount of slots to allocate for the input buffer of the task. Defaults to 1.
- `stream_output_buffer_amount::Union{Int,Nothing}=nothing`: (Streaming only) Specifies the amount of slots to allocate for the output buffer of the task. Defaults to 1.
- `stream_buffer_type::Union{Type,Nothing}=nothing`: (Streaming only) Specifies the type of buffer to use for the input and output buffers of the task. Defaults to `Dagger.ProcessRingBuffer`.
- `stream_max_evals::Union{Int,Nothing}=nothing`: (Streaming only) Specifies the maximum number of times the task will be evaluated before returning a result. Defaults to infinite evaluations.
- `acceleration::Union{Acceleration,Nothing}=nothing`: The acceleration backend used to plan and execute this task (e.g. `DistributedAcceleration`, `MPIAcceleration`). When `nothing`, the current acceleration (`Dagger.current_acceleration()`) is used.
- `arg_accesses::Union{Vector{ArgumentAccess},Nothing}=nothing`: (Datadeps, set automatically when `RECORD_ARG_ACCESSES` is enabled) How the task reads and writes each of its arguments, and each argument's logical identity; see `ArgumentAccess`. `nothing` when not recorded.
- `writes::Union{Vector{Int},Nothing}=nothing`: (Datadeps, set automatically) Indices, among the positional arguments passed to `execute!`, of the arguments this task writes. Lets asynchronous device backends order their own transfers against only the producers of the data they move. `nothing` means unknown.
- `return_type::Union{Type,Nothing}=nothing`: The expected return type of the task's function. When set to a concrete type, it is used as the task's `chunktype` before the task has run (e.g. so downstream metadata and, under MPI, cross-rank type uniformity are known ahead of execution). When `nothing`, the type is left unknown until the result is available.
"""
Base.@kwdef mutable struct Options
    propagates::Union{Vector{Symbol},Nothing} = nothing

    processor::Union{Processor,Nothing} = nothing
    scope::Union{AbstractScope,Nothing} = nothing
    compute_scope::Union{AbstractScope,Nothing} = scope
    result_scope::Union{AbstractScope,Nothing} = nothing
    exec_scope::Union{AbstractScope,Nothing} = nothing
    single::Union{Int,Nothing} = nothing
    proclist = nothing

    get_result::Union{Bool,Nothing} = nothing
    meta::Union{Bool,Nothing} = nothing

    syncdeps::Union{Set{ThunkSyncdep},Nothing} = nothing

    time_util::Union{Dict{Type,Any},Nothing} = nothing
    alloc_util::Union{Dict{Type,UInt64},Nothing} = nothing
    occupancy::Union{Dict{Type,Real},Nothing} = nothing

    checkpoint = nothing
    restore = nothing

    storage::Union{Chunk,Nothing} = nothing
    storage_root_tag = nothing
    storage_leaf_tag::Union{MemPool.Tag,Nothing} = nothing
    storage_retain::Union{Bool,Nothing} = nothing

    name::Union{String,Nothing} = nothing

    tag::Union{UInt32,Nothing} = nothing

    stream_input_buffer_amount::Union{Int,Nothing} = nothing
    stream_output_buffer_amount::Union{Int,Nothing} = nothing
    stream_buffer_type::Union{Type, Nothing} = nothing
    stream_max_evals::Union{Int,Nothing} = nothing

    acceleration::Union{Acceleration,Nothing} = nothing

    writes::Union{Vector{Int},Nothing} = nothing

    arg_accesses::Union{Vector{ArgumentAccess},Nothing} = nothing

    return_type::Union{Type,Nothing} = nothing
end
Options(::Nothing) = Options()
function Options(old_options::NamedTuple)
    new_options = Options()
    options_merge!(new_options, old_options)
    return new_options
end
function Base.copy(old_options::Options)
    new_options = Options()
    options_merge!(new_options, old_options)
    return new_options
end
# Pool of recycled Options (every field is Union{...,Nothing}). Taken by the
# @spawn macro path (whose Options is provably unaliased) and recycled with
# the owning Thunk in `recycle_thunk!`; reset uses setfield! directly to skip
# `setproperty!`'s scope-coupling side effects.
const OPTIONS_POOL = LockedObject(Vector{Options}())
const OPTIONS_POOL_CAP = 4096
@generated function unset_options!(o::Options)
    exprs = [:(setfield!(o, $(QuoteNode(f)), nothing)) for f in fieldnames(Options)]
    return quote
        $(exprs...)
        return o
    end
end
function take_options!(; kwargs...)
    o = @safe_lock_spin1 OPTIONS_POOL pool begin
        isempty(pool) ? nothing : pop!(pool)
    end
    o === nothing && return Options(; kwargs...)
    o = o::Options
    if !isempty(kwargs)
        options_merge!(o, values(kwargs))
        # Mirror the @kwdef constructor's `compute_scope = scope` default
        if haskey(kwargs, :scope) && !haskey(kwargs, :compute_scope)
            setfield!(o, :compute_scope, getfield(o, :scope))
        end
    end
    return o
end
function recycle_options!(o::Options)
    unset_options!(o)
    @safe_lock_spin1 OPTIONS_POOL pool begin
        length(pool) < OPTIONS_POOL_CAP && push!(pool, o)
    end
    return
end

# Merge b -> a, where b takes precedence
function options_merge!(options::Options, source; override=true)
    _options_merge!(options, source, override)
    return options
end
_has_option(options::Union{Options,NamedTuple}, field) = hasproperty(options, field)
_get_option(options::Union{Options,NamedTuple}, field) = getproperty(options, field)
_set_option!(options::Union{Options,NamedTuple}, field, value) = setproperty!(options, field, value)
_has_option(options::Base.Pairs, field) = haskey(options, field)
_get_option(options::Base.Pairs, field) = options[field]
_set_option!(options::Base.Pairs, field, value) = error("Cannot set option in Base.Pairs")
@generated function _options_merge!(options, source, override)
    ex = Expr(:block)
    for field in fieldnames(Options)
        push!(ex.args, quote
            if _has_option(source, $(QuoteNode(field))) && _get_option(source, $(QuoteNode(field))) !== nothing
                if override || _get_option(options, $(QuoteNode(field))) === nothing
                    _set_option!(options,
                                 $(QuoteNode(field)),
                                 _get_option(source, $(QuoteNode(field))))
                end
            end
        end)
    end
    return ex
end
@generated function Base.setproperty!(options::Options, field::Symbol, value)
    # Build a chain of compile-time known field dispatches to avoid the
    # O(n) findfirst(==(field), fieldnames(Options)) at runtime.
    ex = Expr(:block)
    for (fname, ftype) in zip(fieldnames(Options), fieldtypes(Options))
        if fname in (:scope, :compute_scope, :result_scope)
            push!(ex.args, quote
                if field === $(QuoteNode(fname))
                    setfield!(options, :exec_scope, nothing)
                    return setfield!(options, $(QuoteNode(fname)), convert($ftype, value))
                end
            end)
        else
            push!(ex.args, quote
                if field === $(QuoteNode(fname))
                    return setfield!(options, $(QuoteNode(fname)), convert($ftype, value))
                end
            end)
        end
    end
    push!(ex.args, :(throw(ArgumentError("Options has no field $field"))))
    return ex
end

"""
    populate_defaults!(opts::Options, sig::Vector{DataType}) -> Options

Returns a `Options` with default values filled in for a function call with
signature `sig`, if the option was previously unspecified in `opts`.
"""
function populate_defaults!(opts::Options, sig)
    memo = memo_for(SIGNATURE_DEFAULT_MEMO[], sig)
    maybe_default!(opts, memo, 1, Val{:propagates}(), sig)
    maybe_default!(opts, memo, 2, Val{:processor}(), sig)
    maybe_default!(opts, memo, 3, Val{:compute_scope}(), sig)
    maybe_default!(opts, memo, 4, Val{:result_scope}(), sig)
    maybe_default!(opts, memo, 5, Val{:exec_scope}(), sig)
    maybe_default!(opts, memo, 6, Val{:single}(), sig)
    maybe_default!(opts, memo, 7, Val{:proclist}(), sig)
    maybe_default!(opts, memo, 8, Val{:get_result}(), sig)
    maybe_default!(opts, memo, 9, Val{:meta}(), sig)
    maybe_default!(opts, memo, 10, Val{:syncdeps}(), sig)
    maybe_default!(opts, memo, 11, Val{:time_util}(), sig)
    maybe_default!(opts, memo, 12, Val{:alloc_util}(), sig)
    maybe_default!(opts, memo, 13, Val{:occupancy}(), sig)
    maybe_default!(opts, memo, 14, Val{:checkpoint}(), sig)
    maybe_default!(opts, memo, 15, Val{:restore}(), sig)
    maybe_default!(opts, memo, 16, Val{:storage}(), sig)
    maybe_default!(opts, memo, 17, Val{:storage_root_tag}(), sig)
    maybe_default!(opts, memo, 18, Val{:storage_leaf_tag}(), sig)
    maybe_default!(opts, memo, 19, Val{:storage_retain}(), sig)
    maybe_default!(opts, memo, 20, Val{:name}(), sig)
    maybe_default!(opts, memo, 21, Val{:stream_input_buffer_amount}(), sig)
    maybe_default!(opts, memo, 22, Val{:stream_output_buffer_amount}(), sig)
    maybe_default!(opts, memo, 23, Val{:stream_buffer_type}(), sig)
    maybe_default!(opts, memo, 24, Val{:stream_max_evals}(), sig)
    return opts
end
function cached_default_option(::Val{opt}, sig::Signature) where opt
    default_opt = get!(SIGNATURE_DEFAULT_CACHE[], (sig.hash_nokw, opt)) do
        # Julia can splat a Vector{Any} directly, whereas splatting its
        # view boxes the view and allocates an iteration pair per type.
        # Most calls have no kwargs: use the original vector in that case.
        # Keep the kwarg view, without adding a copy on cache hits.
        if length(sig.sig_nokw) == length(sig.sig)
            Dagger.default_option(Val{opt}(), sig.sig...)
        else
            Dagger.default_option(Val{opt}(), sig.sig_nokw...)
        end
    end
    return default_opt
end

# One signature's option defaults, kept in a vector. Filling a task's options used to hash a
# `(signature, option)` tuple into the LFU cache once per unset option (up to 24 times per task);
# consecutive tasks mostly share a signature, so the common case is now an array read. A slot is
# filled on first use from the LFU cache (`cached_default_option`, which stays the source of
# truth and keeps its eviction behaviour), never from a fresh `default_option` call.
const DEFAULT_OPTION_UNFILLED = Ref{Nothing}(nothing)   # sentinel, compared by identity
mutable struct SignatureDefaultMemo
    hash::UInt
    valid::Bool
    const vals::Vector{Any}
end
SignatureDefaultMemo() = SignatureDefaultMemo(UInt(0), false, fill!(Vector{Any}(undef, 24), DEFAULT_OPTION_UNFILLED))
function memo_select!(memo::SignatureDefaultMemo, sig::Signature)
    if !memo.valid || memo.hash != sig.hash_nokw
        fill!(memo.vals, DEFAULT_OPTION_UNFILLED)
        memo.hash = sig.hash_nokw
        memo.valid = true
    end
    return
end
function maybe_default!(opts::Options, memo::SignatureDefaultMemo, idx::Int, ::Val{opt}, sig::Signature) where opt
    if getfield(opts, opt) === nothing
        v = @inbounds memo.vals[idx]
        if v === DEFAULT_OPTION_UNFILLED
            v = cached_default_option(Val{opt}(), sig)
            @inbounds memo.vals[idx] = v
        end
        setfield!(opts, opt, v)
    end
    return
end

const SIGNATURE_DEFAULT_CACHE = TaskLocalValue{BasicLFUCache{Tuple{UInt,Symbol},Any}}(()->BasicLFUCache{Tuple{UInt,Symbol},Any}(256))
# Several memos per task, picked by the signature's hash: a task that places the tasks of a
# Cholesky (potrf, trsm, syrk, gemm interleaved by their completions) sees a different signature
# every few tasks, and a single memo was refilled from the LFU cache (up to 24 hashed lookups) each
# time (10 us at 16 threads, 17 us at 64, against 2 us for a repeated signature). Two signatures
# that share a slot still evict each other, exactly as before.
const SIGNATURE_MEMO_SLOTS = 8
struct SignatureDefaultMemos
    slots::Vector{SignatureDefaultMemo}
end
SignatureDefaultMemos() = SignatureDefaultMemos([SignatureDefaultMemo() for _ in 1:SIGNATURE_MEMO_SLOTS])
@inline function memo_for(memos::SignatureDefaultMemos, sig::Signature)
    memo = @inbounds memos.slots[1 + Int(sig.hash_nokw % UInt(SIGNATURE_MEMO_SLOTS))]
    memo_select!(memo, sig)
    return memo
end
const SIGNATURE_DEFAULT_MEMO = TaskLocalValue{SignatureDefaultMemos}(SignatureDefaultMemos)

# SchedulerOptions integration

function Dagger.options_merge!(topts::Options, sopts::SchedulerOptions)
    function field_merge!(field)
        if getfield(topts, field) === nothing && getfield(sopts, field) !== nothing
            setfield!(topts, field, getfield(sopts, field))
        end
    end
    field_merge!(:single)
    field_merge!(:proclist)
    return topts
end
function Options(sopts::SchedulerOptions)
    new_options = Options()
    Dagger.options_merge!(new_options, sopts)
    return new_options
end

# Scoped Options

const options_context = ScopedValue{NamedTuple}(NamedTuple())

"""
    with_options(f, options::NamedTuple) -> Any
    with_options(f; options...) -> Any

Sets one or more scoped options to the given values, executes `f()`, resets the
options to their previous values, and returns the result of `f()`. This is the
recommended way to set scoped options, as it only affects tasks spawned within
its scope. Note that setting an option here will propagate its value across
Julia or Dagger tasks spawned by `f()` or its callees (i.e. the options
propagate).
"""
function with_options(f, options::NamedTuple)
    # N.B. `merge(prev, ())` is the identity, so an empty `options` would install
    # a scope whose `options_context` value equals the enclosing one -- observably
    # a no-op (nothing else is bound). Returning `f()` directly avoids building a
    # `ScopedValues` Scope/HAMT per call, which matters because Datadeps regions
    # spawn with an empty propagated `NamedTuple` for nearly every task.
    isempty(options) && return f()
    prev_options = options_context[]
    with(options_context => merge(prev_options, options)) do
        f()
    end
end
with_options(f; options...) = with_options(f, NamedTuple(options))

function _without_options(f)
    with(options_context => NamedTuple()) do
        f()
    end
end

"""
    get_options(key::Symbol, default) -> Any
    get_options(key::Symbol) -> Any

Returns the value of the scoped option named `key`. If `option` does not have a
value set, then an error will be thrown, unless `default` is set, in which case
it will be returned instead of erroring.

    get_options() -> NamedTuple

Returns a `NamedTuple` of all scoped option key-value pairs.
"""
get_options() = options_context[]
get_options(key::Symbol) = getproperty(get_options(), key)
function get_options(key::Symbol, default)
    opts = get_options()
    return haskey(opts, key) ? getproperty(opts, key) : default
end

# Dispatch-based setters

"""
    default_option(::Val{name}, Tf, Targs...) where name = value

Defines the default value for option `name` to `value` when Dagger is preparing
to execute a function with type `Tf` with the argument types `Targs`. Users and
libraries may override this to set default values for tasks.

An easier way to define these defaults is with [`@option`](@ref).

Note that the actual task's argument values are not passed, as it may not
always be possible or efficient to gather all Dagger task arguments on one
worker.

This function may be executed within the scheduler, so it should generally be
made very cheap to execute. If the function throws an error, the scheduler will
use whatever the global default value is for that option instead.
"""
function default_option(::Val{name}, Tf, Targs...) where name
    # This fallback never inspects the types; specializing on them constructs
    # otherwise-unused dispatch types on every dynamically-typed cache miss.
    # User overrides still dispatch on the original, concrete argument types.
    @nospecialize Tf Targs
    return nothing
end
default_option(::Val) = throw(ArgumentError("default_option requires a function type and any argument types"))

"""
    @option name myfunc(A, B, C) = value

A convenience macro for defining [`default_option`](@ref). For example:

```julia
Dagger.@option single mylocalfunc(Int) = 1
```

The above call will set the `single` option to `1` for any Dagger task calling
`mylocalfunc(Int)` with an `Int` argument.
"""
macro option(name, ex)
    @capture(ex, f_(args__) = value_)
    args = esc.(args)
    argsyms = map(_->gensym(), args)
    _args = map(arg->:(::$Type{$(argsyms[arg[1]])}), enumerate(args))
    argsubs = map(arg->:($(argsyms[arg[1]])<:$(arg[2])), enumerate(args))
    quote
        Dagger.default_option(::$Val{$name}, ::Type{$typeof($(esc(f)))}, $(_args...)) where {$(argsubs...)} = $(esc(value))
    end
end
