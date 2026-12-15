# Full mode completes a region's tasks itself, so no task queue above the region
# ever sees them. A queue which must see them - one which records its tasks, as
# Enzyme's autodiff queue does, or which orders them - makes the region fall back
# to Datadeps instead.

struct RecordingQueue <: Dagger.AbstractTaskQueue
    upper::Dagger.AbstractTaskQueue
    seen::Vector{Any}
end
RecordingQueue() =
    RecordingQueue(Dagger.get_options(:task_queue, Dagger.DefaultTaskQueue()), Any[])
function Dagger.enqueue!(queue::RecordingQueue, pair::Dagger.DTaskPair)
    push!(queue.seen, pair.task)
    Dagger.enqueue!(queue.upper, pair)
end
function Dagger.enqueue!(queue::RecordingQueue, pairs::Vector{Dagger.DTaskPair})
    append!(queue.seen, map(pair -> pair.task, pairs))
    Dagger.enqueue!(queue.upper, pairs)
end

queue_add_into!(C, B) = (C .+= B; nothing)
queue_region(C, B; kwargs...) = Dagger.spawn_datadeps(; kwargs...) do
    Dagger.@spawn queue_add_into!(InOut(C), In(B))
end

@testset "Full mode and the task queues above it" begin
    @testset "A recording queue sees the region's tasks" begin
        recorder = RecordingQueue()
        C = zeros(4, 4)
        B = ones(4, 4)
        # Expected behavior, so not a warning: one here would use up the
        # once-per-session warning that a region failing to compile needs
        @test_logs min_level=Logging.Warn Dagger.with_options(; task_queue=recorder) do
            Dagger.@reactant mode=:full queue_region(C, B)
        end
        @test length(recorder.seen) == 1
        @test C == B

        # Datadeps' planning keywords still apply when the region falls back
        recorder = RecordingQueue()
        C = zeros(4, 4)
        Logging.with_logger(Logging.NullLogger()) do
            Dagger.with_options(; task_queue=recorder) do
                Dagger.@reactant mode=:full queue_region(C, B; hierarchical=false)
            end
        end
        @test length(recorder.seen) == 1
        @test C == B

        # `must_opt` makes the fallback an error, before anything has run
        C = zeros(4, 4)
        @test_throws Dagger.ReactantOptimizationError Dagger.with_options(; task_queue=RecordingQueue()) do
            Dagger.@reactant mode=:full must_opt=true queue_region(C, B)
        end
        @test C == zeros(4, 4)
    end

    @testset "A queue which only waits for its tasks is bypassed" begin
        C = zeros(4, 4)
        B = ones(4, 4)
        Dagger.wait_all() do
            Dagger.@reactant mode=:full must_opt=true queue_region(C, B)
        end
        @test C == B
    end

    @testset "reactant=nothing opts out of an enclosing Dagger.@reactant" begin
        # Inner mode: nothing is compiled
        Dagger.reactant_cache_clear!()
        A = rand(4, 4)
        Dagger.@reactant must_opt=true Dagger.with_options(; reactant=nothing) do
            @test fetch(Dagger.@spawn A * A) ≈ A * A
        end
        @test Dagger.reactant_cache_size() == 0
        Dagger.@reactant must_opt=true begin
            @test fetch(Dagger.@spawn A * A) ≈ A * A
        end
        @test Dagger.reactant_cache_size() == 1

        # Full mode: the region is planned by Datadeps, so the queue above it
        # sees its tasks (and nothing is compiled)
        Dagger.reactant_cache_clear!()
        recorder = RecordingQueue()
        C = zeros(4, 4)
        B = ones(4, 4)
        Dagger.@reactant mode=:full must_opt=true Dagger.with_options(; reactant=nothing) do
            Dagger.with_options(; task_queue=recorder) do
                queue_region(C, B)
            end
        end
        @test length(recorder.seen) == 1
        @test C == B
        @test Dagger.reactant_cache_size() == 0
    end
end
