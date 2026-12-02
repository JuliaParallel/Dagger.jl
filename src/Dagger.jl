module Dagger

import Serialization
import Serialization: AbstractSerializer, serialize, deserialize

import MemPool
import MemPool: DRef, FileRef, poolget, poolset

import Base: collect, reduce, view
import NextLA
import LinearAlgebra
import LinearAlgebra: Adjoint, BLAS, Diagonal, Bidiagonal, Tridiagonal, LAPACK, LU, LowerTriangular, PosDefException, Transpose, UpperTriangular, UnitLowerTriangular, UnitUpperTriangular, Cholesky, diagind, ishermitian, issymmetric, I
import Random
import Random: AbstractRNG

import UUIDs: UUID, uuid4

if !isdefined(Base, :ScopedValues)
    import ScopedValues: ScopedValue, @with, with
else
    import Base.ScopedValues: ScopedValue, @with, with
end
import TaskLocalValues: TaskLocalValue

if !isdefined(Base, :get_extension)
    import Requires: @require
end

import TimespanLogging
import TimespanLogging: timespan_start, timespan_finish, @logstart, @logfinish

import Adapt

import GPUArraysCore

import Preferences: @load_preference, @set_preferences!

include(joinpath(@__DIR__, "../lib/MetricsTracker/src/MetricsTracker.jl"))
import .MetricsTracker as MT

const reuse_metrics = @load_preference("reuse-metrics", false)
const metrics_path = @load_preference("metrics-path", "dagger-metrics.dat")

if @load_preference("distributed-package") == "DistributedNext"
    import DistributedNext
    import DistributedNext: Future, RemoteChannel, myid, workers, nworkers, procs, remotecall, remotecall_wait, remotecall_fetch, check_same_host
else
    import Distributed
    import Distributed: Future, RemoteChannel, myid, workers, nworkers, procs, remotecall, remotecall_wait, remotecall_fetch, check_same_host
end

import MacroTools: @capture, prewalk

import KernelAbstractions
import KernelAbstractions: @kernel, @index
import Adapt

include("lib/util.jl")
include("utils/dagdebug.jl")

# Type definitions (for MPI/acceleration)
include("types/processor.jl")
include("types/scope.jl")
include("types/memory-space.jl")
include("types/chunk.jl")
include("types/acceleration.jl")

# Distributed data
include("utils/locked-object.jl")
include("utils/tasks.jl")
include("utils/reuse.jl")
include("processor.jl")
include("threadproc.jl")
include("sch_options.jl")
include("context.jl")
include("utils/processors.jl")
include("scopes.jl")
include("utils/scopes.jl")
include("chunks.jl")
include("utils/signature.jl")
include("thunkid.jl")
include("utils/lfucache.jl")
include("options.jl")
include("dtask.jl")
include("cancellation.jl")
include("task-tls.jl")
include("argument.jl")
include("queue.jl")
include("thunk.jl")
include("utils/fetch.jl")
include("utils/chunks.jl")
include("weakchunk.jl")
include("utils/logging.jl")
include("submission.jl")
abstract type MemorySpace end
include("utils/memory-span.jl")
include("utils/interval_tree.jl")
include("utils/libc-array.jl")
include("memory-spaces.jl")
include("acceleration.jl")
include("utils/metrics.jl")
include("rebalance.jl")

# Task scheduling
include("compute.jl")
include("utils/clock.jl")
include("utils/system_uuid.jl")
include("utils/caching.jl")
include("sch/Sch.jl"); using .Sch
include("tochunk.jl")
include("bulk.jl")
include("microtask.jl")
include("owner_computes.jl")

# Data dependency task queue
include("datadeps/types.jl")
include("datadeps/aliasing.jl")
include("datadeps/slotcache.jl")
include("datadeps/chunkview.jl")
include("datadeps/remainders.jl")
include("datadeps/scheduling.jl")
include("datadeps/context.jl")
include("datadeps/slotarenas.jl")
include("datadeps/queue.jl")
include("datadeps/synchronize.jl")
include("datadeps/interop.jl")
include("datadeps/owner_computes.jl")
include("datadeps/hierarchical.jl")

# Stencils
include("utils/haloarray.jl")
include("array/stencil.jl")

# Streaming
include("stream.jl")
include("stream-buffers.jl")
include("stream-transfer.jl")

# File IO
include("file-io.jl")

# Array computations
include("procgrid.jl")
include("array/darray.jl")
include("array/alloc.jl")
include("array/map-reduce.jl")
include("array/copy.jl")
include("array/random.jl")
include("array/operators.jl")
include("array/indexing.jl")
include("array/setindex.jl")
include("array/matrix.jl")
include("array/sparse.jl")
include("array/sort.jl")
include("array/permute.jl")
include("array/linalg.jl")
include("array/mul.jl")
include("array/owner_computes.jl")
include("array/cholesky.jl")
include("array/trsm.jl")
include("array/lu.jl")
include("array/qr.jl")
include("array/svd.jl")
include("array/iterativesolvers.jl")
include("array/sparsedirect.jl")

# GPU
include("gpu.jl")
include("utils/span_copy.jl")

# Logging
include("utils/logging-events.jl")

# Visualization
include("visualization.jl")
include("ui/gantt-common.jl")
include("ui/gantt-text.jl")
include("utils/viz.jl")

"""
    set_distributed_package!(value[="Distributed|DistributedNext"])

Set a [preference](https://github.com/JuliaPackaging/Preferences.jl) for using
either the Distributed.jl stdlib or DistributedNext.jl. You will need to restart
Julia after setting a new preference.
"""
function set_distributed_package!(value)
    MemPool.set_distributed_package!(value)
    TimespanLogging.set_distributed_package!(value)

    @set_preferences!("distributed-package" => value)
    @info "Dagger.jl preference has been set, restart your Julia session for this change to take effect!"
end

# Precompilation
import PrecompileTools: @compile_workload
include("precompile.jl")

function __init__()
    # Clear any precompile-cached UUID for this process: the precompile workload
    # runs system_uuid() and the resulting SYSTEM_UUIDS entry gets baked into
    # the compiled image. Without clearing it here, get!() would return that
    # stale build-time UUID instead of reading the actual runtime UUID file,
    # causing mismatches between process 1 and workers.
    delete!(SYSTEM_UUIDS, myid())
    system_uuid()
    # Likewise, plans computed by the workload must not outlive precompilation.
    empty!(DATADEPS_DAG_SPECS)

    @static if !isdefined(Base, :get_extension)
        @require Distributions="31c24e10-a181-5473-b8eb-7969acd0382f" begin
            include(joinpath(dirname(@__DIR__), "ext", "DistributionsExt.jl"))
        end
        @require Graphs="86223c79-3864-5bf0-83f7-82e725a168b6" begin
            @require GraphViz="f526b714-d49f-11e8-06ff-31ed36ee7ee0" begin
                include(joinpath(dirname(@__DIR__), "ext", "GraphVizExt.jl"))
            end
        end
        @require Colors="5ae59095-9a9b-59fe-a467-6f913c188581" begin
            include(joinpath(dirname(@__DIR__), "ext", "GraphVizSimpleExt.jl"))
            # TODO: Move to Pkg extensions
            @require Luxor="ae8d54c2-7ccd-5906-9d76-62fc9837b5bc" begin
                # Gantt chart renderer
                include("ui/gantt-luxor.jl")
            end
            @require Mux="a975b10e-0019-58db-a62f-e48ff68538c9" begin
                # Gantt chart HTTP server
                include("ui/gantt-mux.jl")
            end
            @require JSON3 = "0f8b85d8-7281-11e9-16c2-39a750bddbf1" begin
                include(joinpath(dirname(@__DIR__), "ext", "JSON3Ext.jl"))
            end
        end
        # TODO: Move to Pkg extensions
        @require ProfileSVG="132c30aa-f267-4189-9183-c8a63c7e05e6" begin
            # Profile renderer
            include("ui/profile-profilesvg.jl")
        end
        @require FFMPEG="c87230d0-a227-11e9-1b43-d7ebe4e7570a" begin
            @require FileIO="5789e2e9-d7fb-5bc7-8068-2c6fae9b9549" begin
                # Video generator
                include("ui/video.jl")
            end
        end
    end
    # Not `1:Threads.nthreads()`: that counts the default pool but numbers it
    # from 1, which is wrong whenever an interactive thread exists (it takes
    # thread 1). We would then run tasks on the interactive thread and never
    # on the last default thread.
    for tid in default_pool_tids()
        add_processor_callback!("__cpu_thread_$(tid)__") do
            ThreadProc(myid(), tid)
        end
    end

    # Set up @dagdebug categories, if specified
    try
        if haskey(ENV, "JULIA_DAGGER_DEBUG")
            empty!(DAGDEBUG_CATEGORIES)
            for category in split(ENV["JULIA_DAGGER_DEBUG"], ",")
                if category != ""
                    push!(DAGDEBUG_CATEGORIES, Symbol(category))
                end
            end
        end
    catch err
        @warn "Error parsing JULIA_DAGGER_DEBUG" exception=err
    end

    DATADEPS_SLOT_REUSE[] = parse(Bool, get(ENV, "JULIA_DAGGER_SLOT_REUSE", "1"))
    HIER_TIMING[] = parse(Bool, get(ENV, "JULIA_DAGGER_HIER_TIMING", "0"))

    # Optionally reload scheduler metrics recorded by a previous session, and
    # keep them journaled so a crash does not lose the cost model. Only the
    # scheduler's own worker owns the file.
    if reuse_metrics && myid() == 1
        try
            if isfile(metrics_path * ".base") || isfile(metrics_path)
                MT.load_metrics!(MT.global_metrics_cache(), metrics_path)
            end
            MT.attach_journal!(MT.global_metrics_cache(), metrics_path)
        catch err
            @warn "Failed to initialize Dagger metrics persistence" exception=err
        end
        atexit() do
            try
                MT.save_metrics!(MT.global_metrics_cache(), metrics_path)
                MT.detach_journal!(MT.global_metrics_cache())
            catch err
                @warn "Failed to save Dagger metrics on exit" exception=err
            end
        end
    end
end

"""
    set_reuse_metrics!(value::Bool)

Set a [preference](https://github.com/JuliaPackaging/Preferences.jl) for whether
to persist scheduler metrics across Julia sessions. Restart Julia for the
change to take effect.
"""
function set_reuse_metrics!(value::Bool)
    @set_preferences!("reuse-metrics" => value)
    @info "Dagger.jl preference has been set, restart your Julia session for this change to take effect!"
end

"""
    set_metrics_path!(value::String)

Set a [preference](https://github.com/JuliaPackaging/Preferences.jl) for the
file path used to persist scheduler metrics. Restart Julia for the change to
take effect.
"""
function set_metrics_path!(value::String)
    @set_preferences!("metrics-path" => value)
    @info "Dagger.jl preference has been set, restart your Julia session for this change to take effect!"
end

end # module
