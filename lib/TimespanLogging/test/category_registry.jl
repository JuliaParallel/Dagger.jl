# Exercise the real registry implementation without resetting the package's
# runtime IDs, which other logging tests (or Dagger) may already be using.
module CategoryRegistryFixture
import TimespanLogging
include(joinpath(@__DIR__, "..", "src", "category.jl"))

struct Probe{N} <: LogCategory end
category_symbol(::Type{Probe{N}}) where N = :registry_probe
const CATEGORIES = [Probe{i} for i in 1:64]

function published_ids()
    holder = _CATEGORY_IDS
    holder isa Dict && return holder
    return @atomic :acquire holder.ids
end

function reset_registry!()
    @lock _CATEGORY_LOCK begin
        holder = _CATEGORY_IDS
        if holder isa Dict
            empty!(holder)
            sizehint!(holder, 0)
        else
            @atomic :release holder.ids = Dict{Type,UInt8}()
        end
        empty!(_CATEGORY_TYPES)
        empty!(_CATEGORY_SYMBOLS)
    end
end

function concurrent_round()
    reset_registry!()
    category_id(Probe{1})
    go = Base.Event()
    reading = Base.Event()
    arrived = Threads.Atomic{Int}(0)
    results = Vector{Any}(undef, 2)
    Threads.@threads :static for side in 1:2
        Threads.atomic_add!(arrived, 1) == 1 && notify(go)
        wait(go)
        if side == 1
            notify(reading)
            failure = nothing
            for _ in 1:5000
                try
                    category_id(Probe{1}) == 0 || error("Registered category ID changed")
                catch err
                    failure = CapturedException(err, catch_backtrace())
                    break
                end
            end
            results[1] = (Threads.threadid(), failure)
        else
            wait(reading)
            for category in CATEGORIES[2:end]
                category_id(category)
            end
            results[2] = Threads.threadid()
        end
    end
    return results
end
end

@testset "Category registry publication" begin
    registry = CategoryRegistryFixture
    registry.reset_registry!()
    first_id = registry.category_id(registry.Probe{1})
    held_snapshot = registry.published_ids()
    next_id = fetch(Threads.@spawn registry.category_id(registry.Probe{2}))
    @test first_id == 0
    @test next_id == 1
    @test held_snapshot[registry.Probe{1}] == first_id
    @test !haskey(held_snapshot, registry.Probe{2})
    @test registry.published_ids()[registry.Probe{2}] == next_id
    @test (@inferred registry.category_id(registry.Probe{1})) == first_id
    @test registry.register_category!(registry.Probe{1}, :different_name) == first_id
    @test registry._CATEGORY_SYMBOLS[1] === :registry_probe

    registry.reset_registry!()
    duplicate = [Threads.@spawn registry.category_id(registry.Probe{1}) for _ in 1:2]
    @test fetch.(duplicate) == UInt8[0, 0]
    @test length(registry.published_ids()) == 1

    # Warm every method before forcing dictionary growth alongside readers.
    for category in registry.CATEGORIES
        registry.category_id(category)
    end
    if Threads.nthreads(:default) > 1
        for _ in 1:64
            results = registry.concurrent_round()
            @test results[1][1] != results[2]
            @test results[1][2] === nothing
        end
    end
    @test [registry.category_id(category) for category in registry.CATEGORIES] == UInt8.(0:63)
    @test_throws ErrorException registry.category_id(registry.Probe{65})
end
