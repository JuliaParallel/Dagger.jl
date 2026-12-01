module TaskFailureHookTests
using Test, Dagger
const Distributed = parentmodule(Dagger.myid)
using .Distributed

struct RecordingAcceleration <: Dagger.Acceleration
    failures::Vector{Any}
end
function Dagger.Sch.task_failed!(accel::RecordingAcceleration, thunk, value)
    push!(accel.failures, (thunk, value))
    return
end

@testset "Failure notifications tolerate absent execution options" begin
    chan = RemoteChannel(()->Channel{Dagger.Sch.AnyTaskResult}(1))
    state = Dagger.Sch.start_state(Dict(), identity, chan,
                                  Dagger.Context([myid()]),
                                  Dagger.Sch.SchedulerOptions())
    try
        failures = Any[]
        accel = RecordingAcceleration(failures)
        source = Dagger.Thunk(identity; options=Dagger.Options(; acceleration=accel))
        # ThunkSpec and the failure-propagation traversal both permit missing
        # options. The notification hook must not prevent a downstream future
        # from receiving the upstream's original exception.
        dependent = Dagger.Thunk(Dagger.ThunkSpec(; id=Dagger.next_id()))
        future = Dagger.ThunkFuture()
        @test dependent.options === nothing
        @test Dagger.futures_push!(dependent, future)
        @test Dagger.deps_push!(source, dependent)
        @atomic dependent.pending_deps = 1
        original = ErrorException("upstream failure survives notification")
        lock(state.lock) do
            Dagger.Sch.set_failed!(state, source; ex=original)
        end
        @test isready(future)
        if isready(future)
            failure = try
                fetch(future; raw=true)
            catch err
                err
            end
            @test failure isa Dagger.DTaskFailedException
            @test failure.ex === original
        end
        @test (@atomic dependent.finished)
        @test (@atomic dependent.errored)
        @test length(failures) == 1
        @test failures[1] == (source, original)
        # A duplicate completion must not notify the acceleration twice.
        @test !Dagger.Sch.store_result!(state, source, original; error=true)
        @test length(failures) == 1

        ordinary = Dagger.Thunk(identity)
        @test Dagger.Sch.task_failed!(ordinary, original) === nothing
        @test length(failures) == 1
    finally
        close(chan)
    end
end
end
