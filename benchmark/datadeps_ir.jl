# Compare ordinary Datadeps with the opt-in fused Julia DAG on CPU.
# Run from the repository root. To use two Distributed workers, add `-p 2`.
#   OPENBLAS_NUM_THREADS=1 julia --project=. --threads=1,0 benchmark/datadeps_ir.jl
# Optional positional arguments: tile count, samples, warmups, then tile lengths.
# Each row reports driver-process allocations and bytes from Base.gc_num.
# `base` and `head` execute the same region with ordinary Datadeps and fusion.
# `plan` measures task capture, alias and dependency analysis, and grouping.
using Distributed, Dagger, LinearAlgebra

@everywhere using Dagger, LinearAlgebra
@everywhere BLAS.set_num_threads(1)

@everywhere function datadeps_ir_reset_tile!(tile, input)
    copyto!(tile, input)
    return nothing
end

const IR_OPERATIONS = (abs, sin, cos, sqrt, sin, abs, cos, sqrt)

function make_fixture(ntiles, tile_length)
    pids = nprocs() == 1 ? [myid()] : workers()
    ntiles >= max(2, length(pids)) || error("Each worker needs a tile")
    processors = map(pids) do pid
        only(filter(proc -> proc isa Dagger.ThreadProc, Dagger.get_processors(Dagger.OSProc(pid))))
    end
    placements = [processors[mod1(i, length(processors))] for i in 1:ntiles]
    scopes = map(Dagger.ExactScope, placements)
    inputs = [collect(range(-1.0, 0.5 + i / ntiles; length=tile_length)) for i in 1:ntiles]
    tasks = [Dagger.@spawn scope=scope copy(input) for (scope, input) in zip(scopes, inputs)]
    foreach(wait, tasks)
    tiles = map(Dagger._resolved_chunk, tasks)
    verify_placement(tiles, placements)

    expected = map(inputs) do input
        output = copy(input)
        for operation in IR_OPERATIONS
            map!(operation, output, output)
        end
        output
    end
    return (; tiles, scopes, placements, inputs, expected)
end

function verify_placement(tiles, placements)
    for (tile, processor) in zip(tiles, placements)
        @assert Dagger.root_worker_id(tile) == Dagger.root_worker_id(processor)
        @assert Dagger.processor(tile) == processor
    end
end

function reset_tiles!(fixture)
    tasks = [Dagger.@spawn scope=scope datadeps_ir_reset_tile!(tile, input)
             for (tile, scope, input) in zip(fixture.tiles, fixture.scopes, fixture.inputs)]
    foreach(wait, tasks)
    return nothing
end

function submit_chain(fixture)
    for (tile, scope) in zip(fixture.tiles, fixture.scopes)
        Dagger.with_options(; scope) do
            for operation in IR_OPERATIONS
                Dagger.fusible_map!(operation, tile)
            end
        end
    end
    return nothing
end

function capture_plan(fixture)
    ir = Dagger.datadeps_ir(() -> submit_chain(fixture))
    placements = repeat(collect(zip(fixture.tiles, fixture.placements)); inner=length(IR_OPERATIONS))
    return Dagger.ir_groups(ir, placements)
end

function verify_execution(execute, fixture, tasks_per_tile)
    reset_tiles!(fixture)
    Dagger.enable_logging!(; all_task_deps=false, tasknames=false)
    logs = try
        execute(() -> submit_chain(fixture))
        Dagger.fetch_logs!()
    finally
        Dagger.disable_logging!()
    end
    owners = map(Dagger.root_worker_id, fixture.tiles)
    for (pid, events) in logs
        tasks = count(event -> event.category == :compute && event.kind == :start, events[:core])
        @assert tasks == count(==(pid), owners) * tasks_per_tile
    end
    @assert all(pid -> haskey(logs, pid), owners)
    return nothing
end

function collect_garbage()
    if nprocs() > 1
        for pid in workers()
            remotecall_fetch(GC.gc, pid)
        end
    end
    GC.gc()
    return nothing
end

function measure(f)
    before = Base.gc_num()
    start = time_ns()
    result = f()
    elapsed_ns = time_ns() - start
    diff = Base.GC_Diff(Base.gc_num(), before)
    return result, (; elapsed_ns, allocations=Base.gc_alloc_count(diff), bytes=diff.allocd)
end

function run_execution(mode, execute, fixture, sample, tile_length)
    reset_tiles!(fixture)
    sample > 0 && collect_garbage()
    _, stats = measure(() -> execute(() -> submit_chain(fixture)))
    verify_placement(fixture.tiles, fixture.placements)
    for (tile, expected) in zip(fixture.tiles, fixture.expected)
        @assert collect(tile) ≈ expected
    end
    if sample > 0
        print_sample(mode, sample, fixture, tile_length, stats)
    end
    return nothing
end

function run_planning(fixture, samples, warmups, tile_length)
    reset_tiles!(fixture)
    stages = length(IR_OPERATIONS)
    expected = [first:(first + stages - 1) for first in 1:stages:(length(fixture.tiles) * stages)]
    for sample in (1-warmups):samples
        sample > 0 && collect_garbage()
        groups, stats = measure(() -> capture_plan(fixture))
        @assert groups == expected
        if sample > 0
            print_sample("plan", sample, fixture, tile_length, stats)
        end
    end
    for (tile, input) in zip(fixture.tiles, fixture.inputs)
        @assert collect(tile) == input
    end
    return nothing
end

function print_sample(mode, sample, fixture, tile_length, stats)
    ntiles = length(fixture.tiles)
    stages = length(IR_OPERATIONS)
    scheduled_tasks = mode == "plan" ? 0 : mode == "head" ? ntiles : ntiles * stages
    owners = join(map(Dagger.root_worker_id, fixture.tiles), ',')
    println(join((mode, sample, ntiles, tile_length, ntiles * stages, scheduled_tasks,
                  ntiles * stages * tile_length, stats.elapsed_ns,
                  stats.allocations, stats.bytes, owners), '\t'))
    flush(stdout)
end

function run_benchmark(ntiles, samples, warmups, tile_lengths)
    println("mode\tsample\ttiles\ttile_length\tlogical_tasks\tscheduled_tasks\tmap_elements\telapsed_ns\tdriver_allocations\tdriver_bytes\ttile_owners")
    for tile_length in tile_lengths
        fixture = make_fixture(ntiles, tile_length)
        verify_execution(Dagger.spawn_datadeps, fixture, length(IR_OPERATIONS))
        verify_execution(Dagger.spawn_datadeps_fused, fixture, 1)
        for sample in (1-warmups):samples
            if isodd(sample)
                run_execution("base", Dagger.spawn_datadeps, fixture, sample, tile_length)
                run_execution("head", Dagger.spawn_datadeps_fused, fixture, sample, tile_length)
            else
                run_execution("head", Dagger.spawn_datadeps_fused, fixture, sample, tile_length)
                run_execution("base", Dagger.spawn_datadeps, fixture, sample, tile_length)
            end
        end
        run_planning(fixture, samples, warmups, tile_length)
    end
    return nothing
end

defaults = (8, 12, 10)
ntiles, samples, warmups = ntuple(i -> i <= length(ARGS) ? parse(Int, ARGS[i]) : defaults[i], 3)
tile_lengths = length(ARGS) > 3 ? parse.(Int, ARGS[4:end]) : [32, 32768]
samples >= 5 && warmups >= 10 && all(>=(2), tile_lengths) ||
    error("Use at least five samples, ten warmups, and two elements per tile")
run_benchmark(ntiles, samples, warmups, tile_lengths)
