using Test

# Load the actual logging/UI helpers with a tiny ImGui stand-in, avoiding native
# window creation and backend initialization on headless test hosts.
module HeadlessDash
using Printf
using TimespanLogging
module CImGui
const visible = Ref(true)
const calls = Symbol[]
Begin(name) = (push!(calls, :begin); visible[])
End() = push!(calls, :end)
Separator() = nothing
PlotLines(label, values, n) = (@assert n == length(values); nothing)
end
include("../src/logging.jl")
include("../src/ui.jl")
end

const Dash = HeadlessDash
@testset "Dashboard helpers" begin
    renderer = Dash.Renderer()
    @test isempty(renderer.logs)
    for visible in (false, true)
        empty!(Dash.CImGui.calls)
        Dash.CImGui.visible[] = visible
        @test isnothing(Dash.render_window!(renderer))
        @test Dash.CImGui.calls == [:begin, :end]
    end

    plots = Ref(0)
    push!(renderer, logs -> (plots[] += 1))
    Dash.TimespanLogging.Events.creation_hook(renderer, Dict(:esat => (work=1.0,)))
    Dash.render_window!(renderer)
    @test plots[] == 1
    @test length(renderer.logs[:esat]) == 1
    Dash.TimespanLogging.Events.deletion_hook(renderer, 1)
    @test isempty(renderer.logs[:esat])

    # A throwing callback must still close the ImGui window.
    push!(renderer, logs -> error("plot failure"))
    empty!(Dash.CImGui.calls)
    @test_throws ErrorException Dash.render_window!(renderer)
    @test Dash.CImGui.calls == [:begin, :end]
end

@testset "Concurrent log delivery and drawing" begin
    renderer = Dash.Renderer()
    @sync begin
        Threads.@spawn for i in 1:500
            Dash.TimespanLogging.Events.creation_hook(renderer,
                Dict(:esat => (work=1.0,), :psat => (cpu=0.5,)))
        end
        for i in 1:500
            Dash.render_window!(renderer)
        end
    end
    @test length(renderer.logs[:esat]) == 500
    @test length(renderer.logs[:psat]) == 500
    Dash.TimespanLogging.Events.deletion_hook(renderer, 250)
    @test length(renderer.logs[:esat]) == 250
    @test length(renderer.logs[:psat]) == 250
end

# Enable under a real display (or xvfb-run) to verify dependency/backend APIs.
if get(ENV, "DAGGER_IMGUI_NATIVE_TEST", "false") == "true"
    using DaggerImGuiDash
    @testset "Native window, plots and callbacks" begin
        renderer = DaggerImGuiDash.Renderer()
        Dash.TimespanLogging.Events.creation_hook(renderer,
            Dict(:esat => (work=0.5,), :psat => (cpu=0.25,)))
        frames = Ref(0)
        push!(renderer, logs -> (frames[] += 1))
        DaggerImGuiDash._run_gui(renderer, 3)
        @test frames[] == 3
        bad_renderer = DaggerImGuiDash.Renderer()
        push!(bad_renderer, logs -> error("native plot failure"))
        @test_throws ErrorException DaggerImGuiDash._run_gui(bad_renderer, 1)
        recovered = DaggerImGuiDash.Renderer()
        recovery_frames = Ref(0)
        push!(recovered, logs -> (recovery_frames[] += 1))
        DaggerImGuiDash._run_gui(recovered, 1)
        @test recovery_frames[] == 1
        if isdefined(DaggerImGuiDash, :ImGuiGLFWBackend)
            backend = DaggerImGuiDash.ImGuiGLFWBackend
            if isdefined(backend, :__GLFW_CONTEXTS)
                @test isempty(backend.__GLFW_CONTEXTS)
            end
        end
    end
end
