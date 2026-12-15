# Layouts (src/autotune/layouts.jl), included by autotune.jl inside its main
# testset.

# Block-size candidates ce2fc5ce (before the generator interface) built for
# `_autotune_block_choices(dims, config, np)`, with `config` from these keywords.
const AUTOTUNE_GOLDEN_BLOCKS = [
    ((4096, 4096), 4, (;)) => [(4096, 1024), (2048, 512), (4096, 2048), (256, 256), (512, 512), (1024, 1024), (1024, 4096)],
    ((4096, 4096), 16, (;)) => [(4096, 256), (2048, 128), (4096, 512), (128, 128), (256, 256), (512, 512), (1024, 1024), (256, 4096)],
    ((100000, 100000), 4, (;)) => [(100000, 25000), (50000, 12500), (100000, 50000), (25000, 100000)],
    ((2048, 2048, 2048), 4, (;)) => [(2048, 2048, 512), (1024, 1024, 256), (2048, 2048, 1024), (512, 512, 512), (1024, 1024, 1024), (512, 2048, 2048), (2048, 512, 2048)],
    ((2048, 2048, 2048), 16, (;)) => [(2048, 2048, 128), (1024, 1024, 64), (2048, 2048, 256), (256, 256, 256), (512, 512, 512), (1024, 1024, 1024), (128, 2048, 2048), (2048, 128, 2048)],
    ((24, 24), 4, (;)) => [(24, 6)],
    ((1000,), 3, (;)) => [(334,)],
    ((513, 1025), 7, (;)) => [(513, 147), (256, 74), (513, 294), (128, 128), (256, 256), (512, 512), (513, 1024), (74, 1025)],
    ((300, 200, 100, 50), 8, (;)) => [(300, 200, 100, 7), (150, 100, 50, 4), (300, 200, 100, 14), (64, 64, 64, 50), (128, 128, 100, 50), (256, 200, 100, 50), (300, 200, 100, 50), (38, 200, 100, 50), (300, 25, 100, 50), (300, 200, 13, 50)],
    ((4096, 4096), 4, (block_scales = [0.25, 4.0],)) => [(4096, 1024), (1024, 256), (4096, 4096), (256, 256), (512, 512), (1024, 1024), (1024, 4096)],
    ((4096, 4096), 4, (block_sizes = [(64, 64), (100, 5000), (7,)],)) => [(4096, 1024), (64, 64), (100, 4096)],
    ((4096, 4096), 4, (max_tiles_per_proc = 4, min_tile_elements = 1000000)) => [(4096, 1024), (2048, 512), (4096, 2048), (1024, 1024), (1024, 4096)],
    ((100000, 100000), 4, (max_tiles_per_proc = 9223372036854775807, min_tile_elements = 0)) => [(100000, 25000), (50000, 12500), (100000, 50000), (64, 64), (128, 128), (256, 256), (512, 512), (1024, 1024), (25000, 100000)],
]

# A generator of square tiles only.
struct AutotuneSquares <: Dagger.AutotuneBlockCandidates
    edges::Vector{Int}
end
Dagger.autotune_block_candidates(g::AutotuneSquares, dims::Dims{2}, np::Int, b::Dagger.AutotuneTileBounds) =
    [Dagger._default_blocksize(dims, np); [(e, e) for e in g.edges if Dagger._autotune_bounded(b, (e, e), dims, np)]]
# A generator that breaks the contract.
struct AutotuneNoDefault <: Dagger.AutotuneBlockCandidates end
Dagger.autotune_block_candidates(::AutotuneNoDefault, dims::Dims{N}, np::Int, b) where N = [ntuple(_ -> 1, N)]

# Every tile on the last processor in the canonical order.
struct AutotuneLastProc <: Dagger.AutotunePlacement end
const AUTOTUNE_LAST_CALLS = Ref(0)
Dagger.autotune_place(::AutotuneLastProc, dims::Dims{N}, bs, procs) where N =
    (AUTOTUNE_LAST_CALLS[] += 1; reshape([last(procs)], ntuple(_ -> 1, N)))
Dagger.autotune_placement_name(::AutotuneLastProc) = "DaggerTests.AutotuneLastProc"
# Two contract violations.
struct AutotuneForeignProc <: Dagger.AutotunePlacement end
Dagger.autotune_place(::AutotuneForeignProc, dims::Dims{N}, bs, procs) where N =
    reshape([Dagger.ThreadProc(typemax(Int), 1)], ntuple(_ -> 1, N))
Dagger.autotune_placement_name(::AutotuneForeignProc) = "DaggerTests.AutotuneForeignProc"
struct AutotuneNamedLike <: Dagger.AutotunePlacement end
Dagger.autotune_placement_name(::AutotuneNamedLike) = "cyclicrow"

# Rejects every configuration but the placement, and checks where it put
# the tiles.
function autotune_on_last(seen)
    before = AUTOTUNE_LAST_CALLS[]
    A = ones(Blocks(4, 4), 8, 8)
    wait(A)
    AUTOTUNE_LAST_CALLS[] > before || throw(Dagger.AutotuneFailure())
    owners = map(autotune_owner, A.chunks)
    push!(seen, owners)
    last_proc = last(Dagger._autotune_layout_processors(Dagger.current_acceleration()))
    all(==(last_proc), owners) || error("the placement was not applied: $owners")
    return owners
end

@testset "Layouts" begin
    defaults = (; block_scales=[0.5, 1.0, 2.0], block_sizes=Vector{Int}[],
        max_tiles_per_proc=64, min_tile_elements=16384, max_tile_elements=0,
        block_candidates=nothing)
    base = Dagger._autotune_config(Dagger.AUTOTUNE_CONFIG[]; defaults...)

    @testset "Block candidates are unchanged" begin
        for ((dims, np, kw), golden) in AUTOTUNE_GOLDEN_BLOCKS
            config = Dagger._autotune_config(base; kw...)
            @test Dagger._autotune_block_choices(dims, config, np) == golden
        end
    end

    @testset "Tile bounds" begin
        b = Dagger.AutotuneTileBounds(64, 16384)
        @test b.max_tile_elements == 0
        @test Dagger._autotune_bounded(b, (512, 512), (4096, 4096), 4)
        @test !Dagger._autotune_bounded(b, (64, 64), (4096, 4096), 4096)    # too small
        @test !Dagger._autotune_bounded(b, (128, 128), (4096, 4096), 4)     # too many
        capped = Dagger.AutotuneTileBounds(64, 16384, 512^2)
        @test Dagger._autotune_bounded(capped, (512, 512), (4096, 4096), 4)
        @test !Dagger._autotune_bounded(capped, (1024, 1024), (4096, 4096), 4)
        # `max_tile_elements` drops large automatic candidates; the default
        # heuristic stays first whatever its size.
        config = Dagger._autotune_config(base; max_tile_elements=512^2)
        list = Dagger._autotune_block_choices((4096, 4096), config, 4)
        @test first(list) == (4096, 1024)
        @test all(bs -> prod(bs) <= 512^2, list[2:end])
        @test list == filter(bs -> bs == (4096, 1024) || prod(bs) <= 512^2,
            Dagger._autotune_block_choices((4096, 4096), base, 4))
        @test_throws ArgumentError Dagger._autotune_config(base; max_tile_elements=-1)
        @test_throws ArgumentError Dagger._autotune_config(base; max_tile_elements=100)
    end

    @testset "Block candidate generators" begin
        config = Dagger._autotune_config(base; block_candidates=AutotuneSquares([64, 256, 1024]))
        @test Dagger._autotune_block_choices((4096, 4096), config, 4) ==
            [(4096, 1024), (256, 256), (1024, 1024)]
        # The generator replaces `block_sizes` and `block_scales`.
        config = Dagger._autotune_config(config; block_sizes=[(7, 7)])
        @test (7, 7) ∉ Dagger._autotune_block_choices((4096, 4096), config, 4)
        bad = Dagger._autotune_config(base; block_candidates=AutotuneNoDefault())
        @test_throws ArgumentError Dagger._autotune_block_choices((4096, 4096), bad, 4)
        @test_throws ArgumentError Dagger._autotune_config(base; block_candidates=:squares)
        # Built-in generators produce the lists the keywords describe.
        @test Dagger.autotune_block_candidates(Dagger.DefaultBlockCandidates([0.5, 1.0, 2.0]),
            (4096, 4096), 4, Dagger.AutotuneTileBounds(64, 16384)) ==
            Dagger._autotune_block_choices((4096, 4096), base, 4)
        @test Dagger.autotune_block_candidates(Dagger.ExplicitBlockCandidates([[64, 64]]),
            (4096, 4096), 4, Dagger.AutotuneTileBounds(64, 16384)) == [(4096, 1024), (64, 64)]
    end

    @testset "User placements" begin
        @test_throws ArgumentError Dagger._autotune_config(base; placements=[AutotuneNamedLike()])
        @test_throws ArgumentError Dagger._autotune_config(base;
            placements=[AutotuneLastProc(), AutotuneLastProc()])
        @test_throws ArgumentError Dagger._autotune_config(base; placements=[:cyclicrow])
        @test_throws ArgumentError Dagger.autotune_register_placement!(AutotuneNamedLike())
        config = Dagger._autotune_config(base; placements=[AutotuneLastProc()])
        @test config.assignment_choices == [config.assignments; AutotuneLastProc()]
        @test isempty(base.assignment_choices)
        accel = Dagger.current_acceleration()
        # Converted to a cyclic grid with the array's shape and processors.
        grid = Dagger._autotune_place_tiles(AutotuneLastProc(), (8, 8), (4, 4), accel)
        @test grid isa Dagger.CyclicProcGrid{2}
        @test grid.procs == [last(Dagger._autotune_layout_processors(accel))]
        @test_throws ArgumentError Dagger._autotune_place_tiles(AutotuneForeignProc(), (8, 8), (4, 4), accel)
        # The allocation path's inferred type is unchanged by user placements.
        @test Base.return_types(Dagger.build_procgrid,
            (Symbol, NTuple{2,Int}, NTuple{2,Int}, typeof(accel))) ==
            [Union{Nothing,Dagger.BlockedProcGrid{2},Dagger.CyclicProcGrid{2}}]

        begin
            # Tuned and replayed in this process; every other configuration
            # is rejected.
            seen = Any[]
            result = Dagger.autotune(autotune_on_last, seen; strategy=:grid, trials=4,
                samples=1, warmup=0, assignments=[:arbitrary], placements=[AutotuneLastProc()])
            @test result.adopted
            Dagger.autotune!(true)
            try
                @test autotune_on_last(Any[]) isa AbstractArray
            finally
                Dagger.autotune!(false)
            end
            # Learned in memory, but saved only once registered.
            saved_names(data) = [get(e, "assignment", nothing) for e in values(data["entries"])]
            lock(Dagger.AUTOTUNE_LOCK) do
                @test "DaggerTests.AutotuneLastProc" ∉ saved_names(Dagger._autotune_saved_data())
            end
            Dagger.autotune_register_placement!(AutotuneLastProc())
            saved = lock(Dagger._autotune_saved_data, Dagger.AUTOTUNE_LOCK)
            try
                @test "DaggerTests.AutotuneLastProc" in saved_names(saved)
                # Restored by name, and only while registered.
                lock(Dagger.AUTOTUNE_LOCK) do
                    parsed = Dagger._autotune_parse_data(saved)
                    @test AutotuneLastProc() in [c.value for c in values(parsed)]
                end
            finally
                lock(() -> delete!(Dagger.AUTOTUNE_PLACEMENTS, "DaggerTests.AutotuneLastProc"),
                    Dagger.AUTOTUNE_LOCK)
            end
            # Unregistered: ignored, with one warning naming the placement.
            Dagger.AUTOTUNE_INVALID_WARNED[] = false
            logger = Test.TestLogger(; min_level=Base.CoreLogging.Warn)
            parsed = Base.CoreLogging.with_logger(logger) do
                lock(() -> Dagger._autotune_parse_data(saved), Dagger.AUTOTUNE_LOCK)
            end
            @test !(AutotuneLastProc() in [c.value for c in values(parsed)])
            @test length(parsed) == length(saved["entries"]) - 1
            record = only(logger.logs)
            @test occursin("not registered", record.message)
            @test "placement \"DaggerTests.AutotuneLastProc\" (not registered)" in record.kwargs[:files]
            Dagger.AUTOTUNE_INVALID_WARNED[] = false
        end
    end
end
