module ReactantExt

import Dagger
import Dagger: ReactantMode, ReactantInner, ReactantFull
import Dagger: ReactantOptimizationError
import Dagger: Chunk, DTask, DTaskPair, Processor, In, Out, InOut, Deps
import Dagger: ScopedValue, with
import Dagger: REACTANT_COMPILE_LOCK, REACTANT_COMPILE_CACHE

import Adapt

import MemPool

import Reactant

import LinearAlgebra

include("ReactantIR.jl")

function __init__()
    Dagger.REACTANT_LOADED[] = true
    Dagger.REACTANT_IRDL_AVAILABLE[] = has_irdl_loader()
    return
end

#############################################################################
# Conversion between plain Julia values and Reactant values
#############################################################################

"Element types which Reactant can represent as device buffers."
const RElType = Union{Bool,
                      Int8, Int16, Int32, Int64,
                      UInt8, UInt16, UInt32, UInt64,
                      Float16, Float32, Float64,
                      ComplexF32, ComplexF64}

#
# Anything which is *not* converted is left alone, and Reactant then bakes it into
# the program it compiles as a constant. For an array that means its entire
# contents: compile time grows faster than the array does (a 2048x2048 `Float64`
# matrix takes ~25s to compile as a constant, against ~0.1s as a buffer), and the
# program cannot be cached (see `cache_key`), so that cost is paid on every call.
# Every array whose data lives in host memory is therefore converted, however it
# is wrapped, and wherever it is found: in a task's arguments, or captured by its
# function.

"""
Array wrappers which only change how their parent is indexed. These are converted
into a buffer of their own, holding just the elements they expose: Datadeps runs
tasks which write to disjoint `view`s of one array concurrently, and writing the
whole parent back on behalf of each of them would lose all but one of their
updates.
"""
const MaterializedWrapper = Union{SubArray, PermutedDimsArray, Base.ReshapedArray,
                                  Base.NonReshapedReinterpretArray, Base.ReshapedReinterpretArray}
const MATERIALIZED_WRAPPERS = Base.uniontypes(MaterializedWrapper)

"""
Array wrappers whose type means something to the functions they are passed to (a
solve with an `UpperTriangular` matrix is a triangular solve). These are rebuilt
around a converted parent, which Reactant traces as it would the wrapper itself.
"""
const StructuredWrapper = Union{LinearAlgebra.Adjoint, LinearAlgebra.Transpose,
                                LinearAlgebra.LowerTriangular, LinearAlgebra.UnitLowerTriangular,
                                LinearAlgebra.UpperTriangular, LinearAlgebra.UnitUpperTriangular,
                                LinearAlgebra.Symmetric, LinearAlgebra.Hermitian,
                                LinearAlgebra.Diagonal}
const STRUCTURED_WRAPPERS = Base.uniontypes(StructuredWrapper)

"Whether the data behind array `x` is in host memory that Reactant can copy from."
function host_backed(@nospecialize(x))
    # Reactant's own arrays are `DenseArray`s too, so this has to come first
    x isa Reactant.RArray && return false
    x isa StridedArray && return true
    x isa Union{MaterializedWrapper,StructuredWrapper} && return host_backed(parent(x))
    return false
end

"""
    is_traceable(x) -> Bool

Whether `x` is an array which should be handed to Reactant as a device buffer of
its own, and thus traced. [`StructuredWrapper`](@ref)s are not, as their parent
is converted instead (see [`is_rewrappable`](@ref)). Anything else that is not an
array is left alone, which means Reactant treats it as a constant of the program
it compiles; so is an array whose data Reactant cannot reach (a `DArray`, say).
"""
function is_traceable(@nospecialize(x))
    x isa AbstractArray || return false
    x isa StructuredWrapper && return false
    eltype(x) <: RElType || return false
    return host_backed(x)
end

"Whether `x` is a [`StructuredWrapper`](@ref) whose parent can be converted."
is_rewrappable(@nospecialize(x)) =
    x isa StructuredWrapper && eltype(x) <: RElType && host_backed(x)

to_reactant_array(x::AbstractArray) = Reactant.to_rarray(x isa Array ? x : Array(x))

"`x`'s wrapper around a different parent, `p`."
rewrap(::LinearAlgebra.Adjoint, p) = LinearAlgebra.Adjoint(p)
rewrap(::LinearAlgebra.Transpose, p) = LinearAlgebra.Transpose(p)
rewrap(::LinearAlgebra.LowerTriangular, p) = LinearAlgebra.LowerTriangular(p)
rewrap(::LinearAlgebra.UnitLowerTriangular, p) = LinearAlgebra.UnitLowerTriangular(p)
rewrap(::LinearAlgebra.UpperTriangular, p) = LinearAlgebra.UpperTriangular(p)
rewrap(::LinearAlgebra.UnitUpperTriangular, p) = LinearAlgebra.UnitUpperTriangular(p)
rewrap(x::LinearAlgebra.Symmetric, p) = LinearAlgebra.Symmetric(p, Symbol(x.uplo))
rewrap(x::LinearAlgebra.Hermitian, p) = LinearAlgebra.Hermitian(p, Symbol(x.uplo))
rewrap(::LinearAlgebra.Diagonal, p) = LinearAlgebra.Diagonal(p)

"""
    copy_covered!(dest, src)

Copies into `dest` the elements of `src` that `dest` exposes, and no others. For
most arrays that is all of them, but a triangular or symmetric wrapper exposes
only one triangle of its parent, and the other may belong to a task running
concurrently (Datadeps tracks triangles separately).
"""
copy_covered!(dest, src) = (copyto!(dest, src); dest)
function copy_triangle!(dest::AbstractMatrix, src::AbstractMatrix, upper::Bool, diagonal::Bool)
    for j in axes(dest, 2), i in axes(dest, 1)
        if (upper ? i < j : i > j) || (diagonal && i == j)
            dest[i, j] = src[i, j]
        end
    end
    return dest
end
copy_covered!(dest::LinearAlgebra.UpperTriangular, src::LinearAlgebra.UpperTriangular) =
    (copy_triangle!(parent(dest), parent(src), true, true); dest)
copy_covered!(dest::LinearAlgebra.UnitUpperTriangular, src::LinearAlgebra.UnitUpperTriangular) =
    (copy_triangle!(parent(dest), parent(src), true, false); dest)
copy_covered!(dest::LinearAlgebra.LowerTriangular, src::LinearAlgebra.LowerTriangular) =
    (copy_triangle!(parent(dest), parent(src), false, true); dest)
copy_covered!(dest::LinearAlgebra.UnitLowerTriangular, src::LinearAlgebra.UnitLowerTriangular) =
    (copy_triangle!(parent(dest), parent(src), false, false); dest)
const SymmetricWrapper = Union{LinearAlgebra.Symmetric,LinearAlgebra.Hermitian}
copy_covered!(dest::SymmetricWrapper, src::SymmetricWrapper) =
    (copy_triangle!(parent(dest), parent(src), dest.uplo == 'U', true); dest)

"""
    ToReactant()
    ToReactant(writebacks)

An Adapt.jl adaptor which replaces the arrays within a value by Reactant arrays,
leaving everything Reactant cannot hold in a buffer alone. Adapt is what walks the
value, so arrays nested in tuples, named tuples, and other containers are
converted too; arrays themselves are converted whole, including `view`s and other
wrappers, rather than by adapting what they wrap.

Given a `writebacks` vector, each converted array is recorded there alongside the
array it came from, which is what [`write_back!`](@ref) later uses to make writes
to those buffers visible again.
"""
struct ToReactant
    writebacks::Union{Vector{Pair{Any,Any}},Nothing}
    # An array passed twice must stay one buffer, or a task which writes to it
    # through one argument would not see the write through the other. This holds
    # for the parent of a wrapper, too, so the table is shared with `unrecorded`.
    converted::IdDict{Any,Any}
    # The arrays whose write-back is already in `writebacks`
    recorded::Base.IdSet{Any}

    ToReactant(writebacks=nothing, converted=IdDict{Any,Any}(), recorded=Base.IdSet{Any}()) =
        new(writebacks, converted, recorded)
end

# The same conversions, without recording their write-backs: what a wrapper's
# parent is converted with, since only what the wrapper exposes is written back
unrecorded(to::ToReactant) = ToReactant(nothing, to.converted, to.recorded)

function record_writeback!(to::ToReactant, @nospecialize(x), @nospecialize(converted))
    to.writebacks === nothing && return
    x in to.recorded && return
    push!(to.recorded, x)
    push!(to.writebacks, x => converted)
    return
end

function convert_array(to::ToReactant, @nospecialize(x::AbstractArray))
    is_traceable(x) || return x
    converted = get!(() -> to_reactant_array(x), to.converted, x)
    record_writeback!(to, x, converted)
    return converted
end

function convert_wrapper(to::ToReactant, @nospecialize(x::StructuredWrapper))
    is_rewrappable(x) || return x
    converted = get(to.converted, x, nothing)
    if converted === nothing
        converted = rewrap(x, Adapt.adapt(unrecorded(to), parent(x)))
        to.converted[x] = converted
    end
    record_writeback!(to, x, converted)
    return converted
end

Adapt.adapt_storage(to::ToReactant, @nospecialize(x::AbstractArray)) = convert_array(to, x)

# Adapt's own rules would rebuild these around their converted parents; see
# `MaterializedWrapper` and `StructuredWrapper` for why they are not
for Wrapper in (MATERIALIZED_WRAPPERS..., Base.LogicalIndex,
                # Not a wrapper, and left alone as before
                LinearAlgebra.Tridiagonal)
    @eval Adapt.adapt_structure(to::ToReactant, @nospecialize(x::$Wrapper)) =
        convert_array(to, x)
end
for Wrapper in STRUCTURED_WRAPPERS
    @eval Adapt.adapt_structure(to::ToReactant, @nospecialize(x::$Wrapper)) =
        convert_wrapper(to, x)
end

"""
    is_closure(f) -> Bool

Whether `f` is a closure that captures something, whose captures Adapt can convert
by rebuilding it. Adapt's rule for that assumes that a function type's parameters
are its captures' types, which holds for closures but not for an arbitrary
callable struct, so it is not applied to anything else.
"""
is_closure(@nospecialize(f)) =
    f isa Function && fieldcount(typeof(f)) > 0 &&
    startswith(String(nameof(typeof(f))), '#')

"""
    convert_function(adaptor, f) -> f′

`f`, with the arrays it captures converted by `adaptor`: a task function which
captures an array (as a broadcast or `map` kernel commonly does) would otherwise
have it baked into its program as a constant.
"""
convert_function(adaptor, @nospecialize(f)) =
    is_closure(f) || f isa Union{Base.Fix1,Base.Fix2} ? Adapt.adapt(adaptor, f) : f

"An Adapt.jl adaptor which replaces Reactant values by plain Julia ones."
struct FromReactant end

Adapt.adapt_storage(::FromReactant, x::Reactant.AbstractConcreteArray) = Array(x)
Adapt.adapt_storage(::FromReactant, x::Reactant.AbstractConcreteNumber{T}) where T =
    convert(T, x)

# Adapt treats an `Array` as a leaf, but a compiled program can return one whose
# elements are Reactant values: Dagger's reductions, for instance, wrap each
# partial result in a 1x1 array. Those elements have to be converted too, or a
# Reactant value ends up in what `sum(::DArray)` hands back to the caller.
function Adapt.adapt_structure(to::FromReactant, x::Array)
    isbitstype(eltype(x)) && return x
    return map(element -> Adapt.adapt(to, element), x)
end

to_reactant(@nospecialize(x), adaptor::ToReactant=ToReactant()) = Adapt.adapt(adaptor, x)
from_reactant(@nospecialize(x)) = Adapt.adapt(FromReactant(), x)

"""
    write_back!(writebacks)

Copies the contents of each Reactant array recorded in `writebacks` back into the
array it was converted from. Reactant writes the results of a mutating computation
into the buffers it was given, so this is what makes in-place task functions
(`BLAS.gemm!` and friends) observable to Dagger.
"""
function write_back!(writebacks::Vector{Pair{Any,Any}})
    for (orig, converted) in writebacks
        copy_covered!(orig, from_reactant(converted))
    end
    return
end

#############################################################################
# Compilation cache
#############################################################################

"""
    Uncacheable

Marks a value which Reactant bakes into a compiled program in a way we cannot
summarize cheaply, making the enclosing call ineligible for caching.
"""
struct Uncacheable end

"""
    cache_key(x) -> key

A summary of `x` which distinguishes any two values that Reactant would compile
differently.

Whatever Reactant bakes into a compiled executable - constants, and the closure
that the resulting program carries - must be *identical* for a cached executable
to be valid, so those values participate in the key by value. Reactant arrays are
passed in at call time, so their type, size and repeated-input identity pattern
matter. Executables have fixed shapes and can deduplicate or donate buffers
according to which arguments were identical during compilation.

A mutable value is summarized as [`Uncacheable`](@ref), since whatever was baked
into the program could since have been written to. That is what makes a task
function which captures a `DArray` compile afresh on every call. (Arrays in host
memory are converted to Reactant arrays before this is asked, wherever they
are, so only values Reactant cannot hold in a buffer are baked in this way.)
"""
cache_key(x) = cache_key(x, nothing)
cache_key(x::Reactant.AbstractConcreteArray, ::Nothing) = (typeof(x), size(x))
function cache_key(x::Reactant.AbstractConcreteArray, ids::IdDict{Any,Int})
    id = get!(ids, x) do
        length(ids) + 1
    end
    return (typeof(x), size(x), id)
end
cache_key(x::Reactant.AbstractConcreteNumber, ids) = typeof(x)
cache_key(x::Union{Number,Char,Symbol,AbstractString,Type,Nothing,Missing}, ids) = x
cache_key(x::Tuple, ids) = map(value -> cache_key(value, ids), x)
cache_key(x::NamedTuple, ids) = (typeof(x), map(value -> cache_key(value, ids), values(x)))
function cache_key(x::T, ids) where T
    # `Array` and friends land here too, and are `Uncacheable` for being mutable:
    # what Reactant baked into the program is their contents
    (isstructtype(T) && !ismutabletype(T)) || return Uncacheable()
    nfields = fieldcount(T)
    nfields == 0 && return T
    return (T, ntuple(idx -> isdefined(x, idx) ? cache_key(getfield(x, idx), ids) : Uncacheable(),
                      nfields))
end

is_cacheable(::Uncacheable) = false
is_cacheable(x::Tuple) = all(is_cacheable, x)
is_cacheable(@nospecialize(x)) = true

# fn_kwargs are compile-time values in Reactant. Pack keyword arguments into
# ordinary inputs so array contents and mutations remain current on cache hits.
struct KeywordCall{F}
    f::F
end
(call::KeywordCall)(args::Tuple, kwargs::NamedTuple) = call.f(args...; kwargs...)

# Likewise, a program reads the buffers that a closure captures from the closure
# it was compiled for. A function whose captures were converted is therefore
# passed as an input too, so that a cached program reads the captures of the
# closure it is called with.
struct InputCall end
(::InputCall)(f, args::Tuple, kwargs::NamedTuple) = f(args...; kwargs...)

function compile_program(f, args::Tuple, kwargs::NamedTuple, f_input::Bool=false)
    Dagger.@dagdebug nothing :reactant "Compiling $(typeof(f)) for Reactant"
    if f_input
        return Reactant.compile(InputCall(), (f, args, kwargs); sync=true)
    elseif isempty(kwargs)
        return Reactant.compile(f, args; sync=true)
    end
    return Reactant.compile(KeywordCall(f), (args, kwargs); sync=true)
end

"Calls `program`, as compiled by `compile_program(f, args, kwargs, f_input)`."
function run_program(program, f, args::Tuple, kwargs::NamedTuple, f_input::Bool)
    if f_input
        return program(f, args, kwargs)
    elseif isempty(kwargs)
        return program(args...)
    end
    return program(args, kwargs)
end

"""
    compiled_program(key, f, args, kwargs, f_input) -> program

Returns a Reactant-compiled version of `f(args...; kwargs...)`, reusing a
previously compiled one when `key` says that it is safe to do so. A `key` which
is not [`is_cacheable`](@ref) forces a fresh compilation.
"""
function compiled_program(key, f, args::Tuple, kwargs::NamedTuple, f_input::Bool)
    # Compilation happens under the lock even when its result cannot be cached,
    # since what the lock is for is keeping Reactant from compiling on several
    # threads at once
    return Base.@lock REACTANT_COMPILE_LOCK begin
        is_cacheable(key) || return compile_program(f, args, kwargs, f_input)
        get!(REACTANT_COMPILE_CACHE, key) do
            compile_program(f, args, kwargs, f_input)
        end
    end
end

# Functions which Reactant was unable to compile, and which are therefore run
# directly from now on. Keyed by function type, as traceability is a property of
# the code a function runs rather than of the arguments it is called with.
const UNTRACEABLE = Set{Type}()

is_untraceable(@nospecialize(F::Type)) =
    Base.@lock REACTANT_COMPILE_LOCK (F in UNTRACEABLE)

"How a task's function is named in the warnings and errors that mention it."
function describe_callable(@nospecialize(F::Type))
    if F <: Function && isdefined(F, :instance)
        return "the task function `$(nameof(F.instance))`"
    end
    # A closure, or a callable object: there is no name worth printing, and the
    # type at least says which captures it was compiled for
    return "the task function of type `$F`"
end

function mark_untraceable!(@nospecialize(F::Type), err, bt)
    fresh = Base.@lock REACTANT_COMPILE_LOCK begin
        F in UNTRACEABLE ? false : (push!(UNTRACEABLE, F); true)
    end
    fresh || return
    # Only the error itself, as tracing failures tend to come with backtraces
    # thousands of frames deep; the full report is available with the `:reactant`
    # debug category enabled
    @warn """Reactant could not compile $(describe_callable(F)), so it will be run without Reactant.
             This is expected for task functions which access their arrays elementwise, such as the kernels of `Dagger.@stencil`.
             Pass `must_opt=true` to make this an error instead.""" exception=err
    Dagger.@dagdebug nothing :reactant "Tracing $F failed:\n$(sprint(showerror, err, bt))"
    return
end

#############################################################################
# Inner mode: compile each task's function individually
#############################################################################

"""
    ReactantCall(f, must_opt)

Wraps a task's function so that it is compiled and executed by Reactant. Kept as
a callable, rather than calling Reactant directly from
`Dagger.reactant_execute!`, so that the call still goes through
`Dagger.execute!` and thus retains all of the processor-specific setup Dagger
normally performs around a task's function.
"""
struct ReactantCall{F}
    f::F
    must_opt::Bool
end

function (rc::ReactantCall)(args...; kwargs...)
    # A function known to be untraceable is not attempted again, unless the caller
    # asked to be told about it
    if !rc.must_opt && is_untraceable(typeof(rc.f))
        return rc.f(args...; kwargs...)
    end
    writebacks = Pair{Any,Any}[]
    adaptor = ToReactant(writebacks)
    rf = convert_function(adaptor, rc.f)
    rargs = to_reactant(args, adaptor)
    rkwargs = to_reactant((; kwargs...), adaptor)
    # Distinct buffers cannot share writes, so arguments whose storage overlaps
    # (two overlapping views, or an array and a view of it) would silently lose
    # all but the last of their writes. Run such a call without Reactant; the
    # function itself is not at fault, so later calls are still attempted.
    overlap = overlapping_arguments(writebacks)
    if overlap !== nothing
        err = ArgumentError("arguments of types $(typeof(first(overlap))) and $(typeof(last(overlap))) share storage, which separate Reactant buffers cannot preserve")
        rc.must_opt && throw(ReactantOptimizationError(describe_callable(typeof(rc.f)), err))
        warn_overlapping_arguments(typeof(rc.f), err)
        return rc.f(args...; kwargs...)
    end
    # Rebuilding a closure whose captures are all left alone gives back an equal
    # (`===`) closure, so this is only set when something was actually converted
    f_input = rf !== rc.f
    # Identity labels are assigned by first occurrence, preserving reuse across
    # fresh buffers while distinguishing f(A, A) from f(B, C).
    key = (f_input, cache_key((rf, rargs, rkwargs), IdDict{Any,Int}()))
    # Tracing failures are recoverable: the arguments Reactant was given are
    # copies, so nothing the task was passed has been touched yet
    program, failure = try
        compiled_program(key, rf, rargs, rkwargs, f_input), nothing
    catch err
        nothing, (err, catch_backtrace())
    end
    if failure !== nothing
        err, bt = failure
        # Thrown from out here, rather than from the handler above, so that the
        # exception Dagger reports is this one rather than its cause
        rc.must_opt && throw(ReactantOptimizationError(describe_callable(typeof(rc.f)), err))
        mark_untraceable!(typeof(rc.f), err, bt)
        return rc.f(args...; kwargs...)
    end
    result = run_program(program, rf, rargs, rkwargs, f_input)
    # Reflect any writes the compiled program made to its arguments (and to the
    # arrays its function captures)
    write_back!(writebacks)
    converted = from_reactant(result)
    Dagger.@dagdebug nothing :reactant "Ran $(typeof(rc.f)), returning $(typeof(result)) as $(typeof(converted))"
    return converted
end

# The buffer that writes to a converted argument land in: a structured wrapper
# shares its parent's
root_buffer(@nospecialize(x)) = x isa StructuredWrapper ? root_buffer(parent(x)) : x

"""
    overlapping_arguments(writebacks) -> Union{Tuple,Nothing}

Two of the arrays recorded in `writebacks` which were converted into different
buffers although their storage overlaps, or `nothing`. Overlap is decided by
Datadeps' aliasing analysis, as for full-mode region inputs; an array passed
twice, or a wrapper and its parent, share one buffer and so are fine.
"""
function overlapping_arguments(writebacks::Vector{Pair{Any,Any}})
    length(writebacks) < 2 && return nothing
    ainfos = map(writeback -> Dagger.AliasingWrapper(Dagger.aliasing(first(writeback), identity)),
                 writebacks)
    for i in eachindex(writebacks), j in (i + 1):lastindex(writebacks)
        root_buffer(last(writebacks[i])) === root_buffer(last(writebacks[j])) && continue
        if Dagger.will_alias(ainfos[i], ainfos[j])
            return (first(writebacks[i]), first(writebacks[j]))
        end
    end
    return nothing
end

warn_overlapping_arguments(@nospecialize(F::Type), err) =
    @warn """Reactant cannot run $(describe_callable(F)) on arguments which share storage, so this call will be run without Reactant.
             Pass `must_opt=true` to make this an error instead.""" exception=err maxlog=1

function Dagger.reactant_execute!(mode::ReactantInner, to_proc::Processor, f, args...; kwargs...)
    @nospecialize f args kwargs
    return Dagger.execute!(to_proc, ReactantCall(f, mode.must_opt), args...; kwargs...)
end

#############################################################################
# Full mode: hand a whole Datadeps region to Reactant
#############################################################################

# Set while a Datadeps region is being captured or traced, so that regions nested
# within it become part of the same program instead of starting their own
const FULL_ACTIVE = ScopedValue{Bool}(false)

"""
    CaptureQueue()

A task queue which records tasks without launching them, used to observe the raw
algorithm of a Datadeps region: no planning, no scheduling, no data movement.
"""
struct CaptureQueue <: Dagger.AbstractTaskQueue
    pairs::Vector{DTaskPair}

    CaptureQueue() = new(DTaskPair[])
end
Dagger.enqueue!(queue::CaptureQueue, pair::DTaskPair) = push!(queue.pairs, pair)
Dagger.enqueue!(queue::CaptureQueue, pairs::Vector{DTaskPair}) = append!(queue.pairs, pairs)
Dagger.datadeps_map_queue(::CaptureQueue) = true

"""
    RegionUnsupported(reason)

Thrown when a Datadeps region cannot be expressed as a Reactant program, which
makes Dagger run the region itself instead (see [`fall_back!`](@ref)).
"""
struct RegionUnsupported <: Exception
    reason::String
end
Base.showerror(io::IO, err::RegionUnsupported) = print(io, err.reason)

# Where each argument of a captured task comes from when the region is traced
struct FromInput
    idx::Int
end
struct FromTask
    idx::Int
end
struct FromConstant
    value::Any
end
"""
    FromTemplate(template)

A value with region inputs inside it: a closure which captures an array, or a
tuple of arrays. `template` is the value with each of those arrays replaced by
its `FromInput`, and is rebuilt around the traced inputs while tracing (see
[`ResolveInputs`](@ref)). Were the value a `FromConstant` instead, Reactant would
bake the arrays' contents into the program.
"""
struct FromTemplate
    template::Any
end

struct RegionCall
    f::Any
    args::Vector{Any}
    kwargs::Vector{Pair{Symbol,Any}}
end

"""
    RegionProgram

The raw algorithm of a Datadeps region: its tasks in submission order, with every
argument resolved to one of the region's inputs, the result of an earlier task, or
a constant.

`sources` records where each input came from (a `Chunk`, or an array passed
directly to a task) so that results can be published back to it, and `data` holds
the input's data as pulled to the calling worker.
"""
struct RegionProgram
    calls::Vector{RegionCall}
    sources::Vector{Any}
    data::Vector{Any}
end
RegionProgram() = RegionProgram(RegionCall[], Any[], Any[])

"Identity of a region input which isn't backed by a `Chunk`."
struct ObjectKey
    id::UInt
end

# Two `Chunk`s referring to the same `DRef` are the same input
input_key(chunk::Chunk) = chunk.handle
input_key(@nospecialize(x)) = ObjectKey(objectid(x))

pull_local(chunk::Chunk) = Dagger.move(Dagger.OSProc(), chunk)
pull_local(@nospecialize(x)) = x

unwrap_dep(dep::In) = dep.x
unwrap_dep(dep::Out) = dep.x
unwrap_dep(dep::InOut) = dep.x
unwrap_dep(dep::Deps) = dep.x
unwrap_dep(@nospecialize(x)) = x

is_function_argument(arg) = Dagger.ispositional(arg) && Dagger.raw_position(arg) == 0

"""
    build_program(pairs) -> RegionProgram

Turns the tasks captured from a Datadeps region into a program that can be traced:
their functions, in submission order, with each argument resolved to one of the
region's inputs, the result of an earlier task, or a constant.

The `In`/`Out`/`InOut` annotations play no part in this. Datadeps guarantees that
a region behaves as if its tasks ran sequentially in submission order, which is
exactly what tracing them in that order produces; Reactant is then free to
recover the parallelism from the data flow it can see.
"""
function build_program(pairs::Vector{DTaskPair})
    program = RegionProgram()
    collector = InputCollector(program)
    task_indices = IdDict{DTask,Int}()

    for pair in pairs
        syncdeps = pair.spec.options.syncdeps
        if syncdeps !== nothing && !isempty(syncdeps)
            throw(RegionUnsupported("full mode cannot preserve explicit synchronization dependencies"))
        end
        f = nothing
        args = Any[]
        kwargs = Pair{Symbol,Any}[]
        for arg in pair.spec.fargs
            value = Dagger.value(arg)
            if is_function_argument(arg)
                if value isa DTask
                    throw(RegionUnsupported("a task's function is itself the result of a task"))
                end
                f = describe_function!(collector, value isa Chunk ? pull_local(value) : value)
                continue
            end
            source = describe_argument!(collector, task_indices, value)
            if Dagger.ispositional(arg)
                push!(args, source)
            else
                push!(kwargs, Dagger.pos_kw(arg) => source)
            end
        end
        push!(program.calls, RegionCall(f, args, kwargs))
        task_indices[pair.task] = length(program.calls)
    end

    return program
end

"The region's inputs, as [`build_program`](@ref) finds them."
struct InputCollector
    program::RegionProgram
    input_indices::Dict{Any,Int}
    input_aliases::Dagger.AliasingLookup
end
InputCollector(program::RegionProgram) =
    InputCollector(program, Dict{Any,Int}(), Dagger.AliasingLookup())

"Whether `x` becomes a region input: an array that Reactant can hold in a buffer."
is_convertible(@nospecialize(x)) = is_traceable(x) || is_rewrappable(x)

"""
    register_input!(collector, source, data) -> FromInput

Makes `data` (pulled from `source`) an input of the region, unless `source`
already is one.
"""
function register_input!(collector::InputCollector, @nospecialize(source), @nospecialize(data))
    key = input_key(source)
    idx = get(collector.input_indices, key, nothing)
    if idx === nothing
        check_input_aliasing!(collector.input_aliases, source)
        program = collector.program
        push!(program.sources, source)
        push!(program.data, data)
        idx = length(program.data)
        collector.input_indices[key] = idx
    end
    return FromInput(idx)
end

function describe_argument!(collector::InputCollector, task_indices, value)
    value = unwrap_dep(value)

    if value isa DTask
        idx = get(task_indices, value, nothing)
        idx === nothing || return FromTask(idx)
        # A task from outside this region, such as a `DArray` chunk which is
        # still the task that produced it; its result is an input to the region
        if !Base.istaskstarted(value)
            throw(RegionUnsupported("a task argument was neither created within this region nor launched"))
        end
        value = fetch(value; raw=true)
    end

    if value isa Chunk
        idx = get(collector.input_indices, input_key(value), nothing)
        idx === nothing || return FromInput(idx)
        data = pull_local(value)
        is_convertible(data) || return describe_value!(collector, data)
        return register_input!(collector, value, data)
    elseif is_convertible(value)
        return register_input!(collector, value, value)
    end

    return describe_value!(collector, value)
end

"""
    CollectInputs(collector)

An Adapt.jl adaptor which makes each array within a value an input of the region
(see [`register_input!`](@ref)), replacing it by its `FromInput`.
"""
struct CollectInputs
    collector::InputCollector
    found::Base.RefValue{Bool}
end
CollectInputs(collector::InputCollector) = CollectInputs(collector, Ref(false))

function collect_input!(to::CollectInputs, @nospecialize(x::AbstractArray))
    is_convertible(x) || return x
    to.found[] = true
    return register_input!(to.collector, x, x)
end
Adapt.adapt_storage(to::CollectInputs, @nospecialize(x::AbstractArray)) = collect_input!(to, x)
# Each wrapper is an input of its own, rather than being rebuilt around one
for Wrapper in (MATERIALIZED_WRAPPERS..., STRUCTURED_WRAPPERS...)
    @eval Adapt.adapt_structure(to::CollectInputs, @nospecialize(x::$Wrapper)) =
        collect_input!(to, x)
end

"Values within which [`CollectInputs`](@ref) looks for arrays."
has_parts(@nospecialize(x)) =
    x isa Union{Tuple,NamedTuple,Base.Fix1,Base.Fix2} || is_closure(x)

"""
    describe_template!(collector, value) -> template or nothing

`value` with the arrays within it made inputs of the region (see
[`FromTemplate`](@ref)), or `nothing` if it has none.
"""
function describe_template!(collector::InputCollector, @nospecialize(value))
    has_parts(value) || return nothing
    adaptor = CollectInputs(collector)
    template = Adapt.adapt(adaptor, value)
    return adaptor.found[] ? template : nothing
end

function describe_value!(collector::InputCollector, @nospecialize(value))
    template = describe_template!(collector, value)
    template === nothing || return FromTemplate(template)
    return as_constant(value)
end

# A task's function is a constant as before, unless it captures arrays. Unlike an
# argument it may be a mutable callable: it is not written to by being called.
function describe_function!(collector::InputCollector, @nospecialize(f))
    template = describe_template!(collector, f)
    return template === nothing ? f : FromTemplate(template)
end

"An Adapt.jl adaptor which rebuilds a [`FromTemplate`](@ref) around `inputs`."
struct ResolveInputs{I<:Tuple}
    inputs::I
end
Adapt.adapt_storage(to::ResolveInputs, x::FromInput) = to.inputs[x.idx]

resolve_template(to::ResolveInputs, @nospecialize(x)) = x
resolve_template(to::ResolveInputs, x::FromTemplate) = Adapt.adapt(to, x.template)

# Independently converted inputs cannot preserve distinct overlapping views.
# Inspect source storage, including Chunk owners: pulling two remote aliases
# separately can already have turned them into disjoint local copies.
function check_input_aliasing!(lookup::Dagger.AliasingLookup, source)
    ainfo = Dagger.AliasingWrapper(Dagger.aliasing(source, identity))
    idx = push!(lookup, ainfo)
    candidates = intersect(lookup, ainfo; ainfo_idx=idx)
    for other_idx in candidates.to_consider
        other_idx == idx && continue
        if Dagger.will_alias(ainfo, lookup.ainfos[other_idx])
            throw(RegionUnsupported("distinct region inputs share storage; full mode cannot preserve their aliases"))
        end
    end
    return
end

# Anything Reactant cannot hold in a buffer is baked into the program instead,
# which is only sound if it cannot change: a mutable argument (a `Ref` used as a
# scalar output, say) would be written to while tracing and never again
function as_constant(@nospecialize(value))
    if ismutable(value)
        throw(RegionUnsupported("a task takes a mutable $(typeof(value)), which Reactant cannot write to"))
    end
    return FromConstant(value)
end

# Keyed on the converted inputs, which carry what a wrapper input's type does not
# (which triangle a `Symmetric` refers to, say)
program_cache_key(program::RegionProgram, inputs::Tuple) =
    (:reactant_full,
     Tuple(map(call_cache_key, program.calls)),
     map(cache_key, inputs))
call_cache_key(call::RegionCall) =
    (cache_key(call.f),
     Tuple(map(argument_cache_key, call.args)),
     Tuple(map(kwarg -> (first(kwarg), argument_cache_key(last(kwarg))), call.kwargs)))
argument_cache_key(arg::FromInput) = arg
argument_cache_key(arg::FromTask) = arg
argument_cache_key(arg::FromConstant) = cache_key(arg.value)
# A template's inputs are `FromInput`s, so this is a summary of its structure
argument_cache_key(arg::FromTemplate) = cache_key(arg)

"""
    TracedTask(value)

Stands in for a `DTask` while code is being traced by Reactant. Since tasks are
executed inline into the trace, the task's result is already available.
"""
struct TracedTask{T}
    value::T
end
Base.fetch(task::TracedTask; kwargs...) = task.value
Base.wait(::TracedTask) = nothing
Base.isready(::TracedTask) = true

# Where a task's result is to be found once the compiled program has run
struct ResultOutput
    idx::Int    # position in the program's return value
end
struct ResultInput
    idx::Int    # one of the region's inputs, which the program wrote in place
end
struct ResultConstant
    value::Any  # what the result evaluated to while tracing
end

"""
    RegionTrace(program)

The bookkeeping that [`trace_region`](@ref) fills in while a region is traced:
where each task's result is to be found afterwards, and the traced values that
the compiled program must return for that to be possible.
"""
struct RegionTrace
    program::RegionProgram
    results::Vector{Any}
    outputs::Vector{Any}
end
RegionTrace(program::RegionProgram) =
    RegionTrace(program, Vector{Any}(undef, length(program.calls)), Any[])

"A Reactant-compiled Datadeps region, together with how to read its results."
struct CompiledRegion
    program::Any
    results::Vector{Any}
end
CompiledRegion(compiled, trace::RegionTrace) = CompiledRegion(compiled, trace.results)

is_traced(@nospecialize(x)) = x isa Reactant.TracedRArray || x isa Reactant.TracedRNumber ||
                              (x isa StructuredWrapper && is_traced(parent(x)))
contains_traced(@nospecialize(x)) = is_traced(x)
contains_traced(x::Union{Tuple,NamedTuple}) = any(contains_traced, x)

# Values which a compiled program produces identically on every execution, and
# which can therefore be recorded once, while tracing
is_trace_constant(@nospecialize(x)) =
    x isa Union{Nothing,Missing,Number,Char,Symbol,AbstractString,Type}
is_trace_constant(x::Union{Tuple,NamedTuple}) = all(is_trace_constant, x)

"""
    classify_result!(trace, result, input_ids) -> ResultOutput | ResultInput | ResultConstant

Decides how `result`, produced by a task while tracing, will be recovered once the
compiled program has run.

A result which is one of the program's own buffers - which is what the in-place
tasks of a Datadeps region typically return - is read back from that buffer. This
matters for more than tidiness: returning every task's result separately would
cost a buffer per task, which for an algorithm like a blocked Cholesky is far more
memory than the arrays being factored.

A result which is not traced at all was baked into the program by Reactant, so it
is the same on every execution and can be recorded here. Anything else - a plain
array, say, which may well have been freshly computed - would not be, so it makes
the region unsupported.
"""
function classify_result!(trace::RegionTrace, @nospecialize(result), input_ids::IdDict{Any,Int})
    if contains_traced(result)
        idx = is_traced(result) ? get(input_ids, result, 0) : 0
        idx == 0 || return ResultInput(idx)
        push!(trace.outputs, result)
        return ResultOutput(length(trace.outputs))
    elseif is_trace_constant(result)
        return ResultConstant(result)
    end
    throw(RegionUnsupported("a task returned a $(typeof(result)), which Reactant cannot return from a compiled program"))
end

# The trace currently being built. Read at trace time only, which is what lets
# `trace_region` below be a plain function: were the region carried in a closure
# instead, Reactant would trace through it (and through every `Chunk` and `DArray`
# that the region references) on every compilation.
const CURRENT_TRACE = ScopedValue{Union{RegionTrace,Nothing}}(nothing)

resolve_argument(arg::FromInput, inputs, results) = inputs[arg.idx]
resolve_argument(arg::FromTask, inputs, results) = results[arg.idx]
resolve_argument(arg::FromConstant, inputs, results) = arg.value
resolve_argument(arg::FromTemplate, inputs, results) = resolve_template(ResolveInputs(inputs), arg)

function trace_region(inputs::Vararg{Any,N}) where N
    trace = CURRENT_TRACE[]::RegionTrace
    program = trace.program
    resolver = ResolveInputs(inputs)

    # Reactant may trace a program more than once, so start from a clean slate
    empty!(trace.outputs)
    input_ids = IdDict{Any,Int}()
    for (idx, input) in enumerate(inputs)
        input_ids[input] = idx
    end

    results = Vector{Any}(undef, length(program.calls))
    for (idx, call) in enumerate(program.calls)
        args = Any[resolve_argument(arg, inputs, results) for arg in call.args]
        kwargs = NamedTuple(key => resolve_argument(arg, inputs, results)
                            for (key, arg) in call.kwargs)
        result = resolve_template(resolver, call.f)(args...; kwargs...)
        results[idx] = result
        # Note where each task's result will be found, so that the task it came
        # from can be completed with it and thus be `fetch`ed as usual
        trace.results[idx] = classify_result!(trace, result, input_ids)
    end
    return Tuple(trace.outputs)
end

"""
    compiled_region(program, inputs) -> CompiledRegion

Compiles `program` for `inputs`, reusing a previously compiled region when it is
safe to do so (see [`cache_key`](@ref)).
"""
function compiled_region(program::RegionProgram, inputs::Tuple)
    trace = RegionTrace(program)
    compile() = with(CURRENT_TRACE => trace) do
        CompiledRegion(compile_program(trace_region, inputs, NamedTuple()), trace)
    end
    key = program_cache_key(program, inputs)
    return Base.@lock REACTANT_COMPILE_LOCK begin
        is_cacheable(key) || return compile()
        get!(compile, REACTANT_COMPILE_CACHE, key)::CompiledRegion
    end
end

"""
    may_bypass(queue::AbstractTaskQueue) -> Bool

Whether a full-mode region may run its tasks without enqueueing them in `queue`,
the task queue that the region was launched within. Full mode captures a
region's tasks and completes them itself, so no queue above the region ever sees
them. That is harmless for Dagger's default queue, and for a `WaitAllQueue`
(whose only job is to wait for its tasks, which are complete once the region
returns), but not for a queue that records the tasks it is given (as Enzyme's
autodiff queue does: it would compute gradients without them), or that orders
them against other tasks (`spawn_sequential`, `spawn_bulk`, an enclosing
Datadeps region). Queues are therefore assumed to need their tasks unless they
are known not to.
"""
may_bypass(@nospecialize(queue::Dagger.AbstractTaskQueue)) = false
may_bypass(::Dagger.DefaultTaskQueue) = true
may_bypass(queue::Dagger.WaitAllQueue) = may_bypass(queue.upper_queue)

function Dagger.reactant_spawn_datadeps(mode::ReactantFull, f; kwargs...)
    # A nested region is already part of the enclosing region's program
    FULL_ACTIVE[] && return f()
    upper = Dagger.get_options(:task_queue, Dagger.DefaultTaskQueue())
    if !may_bypass(upper)
        err = RegionUnsupported("the region was launched within a $(nameof(typeof(upper))), which would not see its tasks under full mode")
        mode.must_opt && throw(ReactantOptimizationError("a Datadeps region", err))
        # Not a warning: this is how full mode is meant to behave under such a
        # queue (every gradient taken through Enzyme's autodiff queue, say), and
        # a warning here would use up the once-per-session warning that a real
        # failure to compile a region needs
        Dagger.@dagdebug nothing :reactant "Running a Datadeps region without Reactant: $(err.reason)"
        return Dagger._spawn_datadeps(f; kwargs...)
    end
    return with(FULL_ACTIVE => true) do
        run_full_region(f, mode.must_opt; kwargs...)
    end
end

function run_full_region(f, must_opt::Bool; kwargs...)
    # Capture the region's raw algorithm, without planning or scheduling it
    queue = CaptureQueue()
    result = Dagger.with_options(f; task_queue=queue)
    pairs = queue.pairs
    isempty(pairs) && return result

    # Nothing below touches the region's own data until the program has run to
    # completion (Reactant works on copies of it), so any failure along the way
    # can still be answered by handing the region back to Dagger
    local region, outputs, updated
    failure = nothing
    try
        program = build_program(pairs)
        Dagger.@dagdebug nothing :reactant "Tracing $(length(program.calls)) task(s) over $(length(program.data)) input(s)"
        inputs = ntuple(idx -> to_reactant_input(program.data[idx]), length(program.data))
        region = compiled_region(program, inputs)
        outputs = region.program(inputs...)
        # Publish the results back to where the region's arguments live
        updated = map(from_reactant, inputs)
        for idx in 1:length(program.sources)
            writeback_input!(program.sources[idx], updated[idx])
        end
    catch err
        failure = (err, catch_backtrace())
    end
    if failure !== nothing
        err, bt = failure
        # Thrown from out here, rather than from the handler above, so that the
        # exception Dagger reports is this one rather than its cause
        must_opt && throw(ReactantOptimizationError("a Datadeps region of $(length(pairs)) task(s)", err))
        fall_back!(pairs, err, bt; kwargs...)
        return result
    end

    complete_tasks!(pairs, region, outputs, updated)

    return result
end

# Make each captured task's result available, as the scheduler would have
function complete_tasks!(pairs::Vector{DTaskPair}, region::CompiledRegion,
                         outputs::Tuple, updated::Tuple)
    for (idx, pair) in enumerate(pairs)
        value = result_value(region.results[idx], outputs, updated)
        Dagger.complete_unlaunched!(pair.task, Dagger.tochunk(value))
    end
    return
end

result_value(result::ResultOutput, outputs, updated) = from_reactant(outputs[result.idx])
result_value(result::ResultInput, outputs, updated) = updated[result.idx]
result_value(result::ResultConstant, outputs, updated) = result.value

"""
    fall_back!(pairs, err, bt)

Runs the region made up of `pairs` through Datadeps, because Reactant could not
run it (`err`). Regions differ widely in what they ask of Reactant, and a region
it cannot handle is not a reason to fail: the same code should keep working, just
without Reactant.
"""
function fall_back!(pairs::Vector{DTaskPair}, err, bt; kwargs...)
    warn_fall_back(err)
    Dagger.@dagdebug nothing :reactant "Region of $(length(pairs)) task(s) failed:\n$(sprint(showerror, err, bt))"
    Dagger.launch_datadeps_tasks!(pairs; kwargs...)
    return
end

warn_fall_back(err) =
    @warn """Reactant could not run a Datadeps region, so it will be run by Dagger instead.
             Enable the `:reactant` debug category for the regions and errors involved, or pass `must_opt=true` to make this an error.""" exception=err maxlog=1

function writeback_input!(source::Chunk, updated)
    MemPool.access_ref(source.handle, updated) do stored, updated
        stored === updated || copy_covered!(stored, updated)
        return
    end
    return
end
writeback_input!(source, updated) = (copy_covered!(source, updated); nothing)

# A wrapper input is rebuilt around its converted parent, as in inner mode
to_reactant_input(@nospecialize(x)) =
    is_rewrappable(x) ? convert_wrapper(ToReactant(), x) : to_reactant_array(x)

#############################################################################
# Overlays: how Dagger's API behaves within Reactant-traced code
#############################################################################

# Traced code has no scheduler to submit to and no worker to run on, so a spawned
# task is simply executed inline, becoming part of the program being traced.
Reactant.@reactant_overlay function Dagger.spawn(f, args...; kwargs...)
    return traced_spawn(f, args, kwargs)
end
Reactant.@reactant_overlay function Dagger.typed_spawn(f, args...; kwargs...)
    return traced_spawn(f, args, kwargs)
end

function traced_spawn(f, args, kwargs)
    if length(args) >= 1 && first(args) isa Dagger.Options
        args = args[2:end]
    end
    new_args = map(traced_argument, args)
    new_kwargs = NamedTuple(key => traced_argument(value) for (key, value) in kwargs)
    return TracedTask(f(new_args...; new_kwargs...))
end

function traced_argument(arg)
    arg = unwrap_dep(arg)
    arg isa TracedTask && return arg.value
    arg isa Chunk && return pull_local(arg)
    return arg
end

# `task_processor` is defined in terms of a running `DTask`, which traced code
# need not be; report the processor that the trace is being built on instead.
Reactant.@reactant_overlay Dagger.task_processor() =
    Dagger.in_task() ? Dagger.get_tls().processor :
                       Dagger.ThreadProc(Dagger.myid(), Threads.threadid())

#############################################################################
# Kernels which Reactant cannot trace as written
#############################################################################

# `LAPACK.potrf!` is a `ccall` into LAPACK, which Reactant cannot trace, so
# Dagger's Cholesky panel factorization gets a traced implementation here.
#
# `info` is returned as a plain `0`, rather than a traced value, so that the
# positive-definiteness check in `potrf_checked!` remains a trace-time branch;
# the consequence is that a non-positive-definite matrix is not detected under
# Reactant. XLA's Cholesky also zeroes the triangle that `potrf!` would have left
# untouched, which is unobservable through the `Cholesky` factorization object
# that Dagger returns.
function Dagger.potrf_checked!(uplo, A::Reactant.AnyTracedRArray{T,2}, info_arr) where T
    lower = is_lower(uplo)
    factors = Reactant.Ops.cholesky(Reactant.TracedUtils.materialize_traced_array(A); lower)
    copyto!(A, factors)
    return A, 0
end

is_lower(uplo::AbstractChar) = uplo == 'L' || uplo == 'l'

# Reactant lowers `BLAS.syrk!` to an `enzymexla.blas_syrk` op which, as of
# Reactant v0.2.279, interprets `uplo` in row-major terms and so updates the
# opposite triangle of `C` from what BLAS does. Dagger's Cholesky relies on
# `syrk!` for its trailing updates, so compute it here from operations whose
# behavior is unambiguous - the same way Reactant itself implements `syr2k!` and
# `herk!`.
Reactant.@reactant_overlay function LinearAlgebra.BLAS.syrk!(uplo::AbstractChar,
                                                             trans::AbstractChar,
                                                             alpha::Number,
                                                             A::Reactant.AnyTracedRMatrix,
                                                             beta::Number,
                                                             C::Reactant.AnyTracedRMatrix)
    A = Reactant.TracedUtils.materialize_traced_array(A)
    product = trans == 'N' || trans == 'n' ? A * transpose(A) : transpose(A) * A
    updated = alpha .* product .+ beta .* C
    if is_lower(uplo)
        LinearAlgebra.LowerTriangular(C) .= LinearAlgebra.LowerTriangular(updated)
    else
        LinearAlgebra.UpperTriangular(C) .= LinearAlgebra.UpperTriangular(updated)
    end
    return C
end

end # module
