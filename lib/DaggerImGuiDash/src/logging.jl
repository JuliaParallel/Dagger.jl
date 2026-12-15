using TimespanLogging

"""
    Renderer()

Collect saturation events for [`run_gui`](@ref). Register the renderer in both
`creation_handlers` and `deletion_handlers` of a TimespanLogging `LogWindow`.
Log updates, plot callbacks, and GUI reads share a lock.
"""
struct Renderer
    logs::Dict{Symbol,Vector{Any}}
    custom_plots::Vector{Base.Callable}
    lock::ReentrantLock
end
Renderer(logs, custom_plots) = Renderer(logs, custom_plots, ReentrantLock())
Renderer() = Renderer(Dict{Symbol,Vector{Any}}(), Base.Callable[])

"""
    push!(renderer::Renderer, plot)

Register a callback `plot(logs)` drawn after the saturation plots. The callback
runs on the GUI task while the renderer lock protects the supplied log dictionary.
"""
Base.push!(r::Renderer, f::Base.Callable) = lock(r.lock) do
    push!(r.custom_plots, f)
end

function TimespanLogging.Events.creation_hook(r::Renderer, log)
    lock(r.lock) do
        for id in keys(log)
            log_vec = get!(r.logs, id) do
                []
            end
            push!(log_vec, log[id])
        end
    end
end
function TimespanLogging.Events.deletion_hook(r::Renderer, idx)
    lock(r.lock) do
        for id in keys(r.logs)
            deleteat!(r.logs[id], 1:idx)
        end
    end
end
