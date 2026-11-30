# DaggerImGuiDash

A native ImGui dashboard for TimespanLogging saturation events. Develop the
subpackage alongside the Dagger checkout:

```julia
using Pkg
Pkg.develop(path="lib/DaggerImGuiDash")
```

Create a renderer and attach it to a rolling log window. Use this log sink for
work that should appear in the dashboard:

```julia
using DaggerImGuiDash, TimespanLogging

renderer = DaggerImGuiDash.Renderer()
sink = TimespanLogging.MultiEventLog()
sink[:core] = TimespanLogging.Events.CoreMetrics()
sink[:esat] = TimespanLogging.Events.EventSaturation()
window = TimespanLogging.Events.LogWindow(5 * 10^9, :core)
push!(window.creation_handlers, renderer)
push!(window.deletion_handlers, renderer)
sink.aggregators[:window] = window

DaggerImGuiDash.run_gui(renderer)
```

The window stays open until closed. A renderer with no events displays an empty
window. Custom plots can be registered with `push!(renderer, logs -> ...)` and
are drawn on the GUI task. The renderer synchronizes log updates and drawing;
callbacks should draw from the supplied logs without waiting for event producers.

The bounded tests in `test/runtests.jl` exercise log retention, concurrent hooks,
and window lifecycle using a small ImGui mock. They do not require a display or
create an OpenGL context.
