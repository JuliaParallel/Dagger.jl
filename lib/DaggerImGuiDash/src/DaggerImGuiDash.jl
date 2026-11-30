module DaggerImGuiDash

using Printf

include("logging.jl")
include("ui.jl")

using CImGui
using ModernGL
using GLFW

@static if isdefined(CImGui, :set_backend)
function _run_gui(r::Renderer, frame_limit)
    CImGui.set_backend(:GlfwOpenGL3)
    context = CImGui.CreateContext()
    CImGui.StyleColorsDark()
    frames = Ref(0)
    # The upstream render loop logs callback exceptions instead of throwing.
    # Exit it cleanly, then propagate our callback's failure after its cleanup.
    failure = Ref{Union{Nothing,Some{Any}}}(nothing)
    result = CImGui.render(context; window_title="DaggerImGuiDash") do
        try
            render_window!(r)
        catch err
            failure[] = Some{Any}(err)
            return :imgui_exit_loop
        end
        yield()
        frames[] += 1
        if frame_limit !== nothing && frames[] >= frame_limit
            return :imgui_exit_loop
        end
        return nothing
    end
    # Some backend versions offer an asynchronous render loop. Preserve the
    # public function's existing blocking behavior and propagate loop failures.
    result isa Task && fetch(result)
    failure[] === nothing || throw(something(failure[]))
    return
end
else
import CImGui: ImGuiGLFWBackend
if CImGui.opengl_major_version == 2
    import CImGui: ImGuiOpenGL2Backend
    const OpenGLBackend = ImGuiOpenGL2Backend
else
    import CImGui: ImGuiOpenGLBackend
    const OpenGLBackend = ImGuiOpenGLBackend
end
function _run_gui(r::Renderer, frame_limit)
    window = GLFW.Window(;name="DaggerImGuiDash", windowhints=[], contexthints=[
        (GLFW.CONTEXT_VERSION_MAJOR, 2), (GLFW.CONTEXT_VERSION_MINOR, 0),
    ])
    context = nothing
    glfw_context = nothing
    opengl_context = nothing
    try
        GLFW.MakeContextCurrent(window)
        GLFW.SwapInterval(1)
        context = CImGui.CreateContext()
        CImGui.StyleColorsDark()
        CImGui.AddFontDefault(unsafe_load(CImGui.GetIO().Fonts))
        glfw_context = ImGuiGLFWBackend.create_context(window.handle, install_callbacks=true)
        ImGuiGLFWBackend.init(glfw_context)
        opengl_context = OpenGLBackend.create_context(130)
        OpenGLBackend.init(opengl_context)
        frames = 0
        while GLFW.WindowShouldClose(window) == 0
            GLFW.PollEvents()
            OpenGLBackend.new_frame(opengl_context)
            ImGuiGLFWBackend.new_frame(glfw_context)
            CImGui.NewFrame()
            render_window!(r)
            CImGui.Render()
            GLFW.MakeContextCurrent(window)
            display_w, display_h = GLFW.GetFramebufferSize(window)
            glViewport(0, 0, display_w, display_h)
            glClearColor(0.45f0, 0.55f0, 0.60f0, 1.0f0)
            glClear(GL_COLOR_BUFFER_BIT)
            OpenGLBackend.render(opengl_context)
            GLFW.MakeContextCurrent(window)
            GLFW.SwapBuffers(window)
            yield()
            frames += 1
            frame_limit !== nothing && frames >= frame_limit && break
        end
    finally
        # Cleanup also covers failures during initialization. Nested finally
        # blocks release remaining resources even if a backend shutdown fails.
        try
            opengl_context === nothing || OpenGLBackend.shutdown(opengl_context)
        finally
            try
                if glfw_context !== nothing
                    try
                        ImGuiGLFWBackend.shutdown(glfw_context)
                    finally
                        if isdefined(ImGuiGLFWBackend, :release_context)
                            ImGuiGLFWBackend.release_context(glfw_context)
                        end
                    end
                end
            finally
                try
                    context === nothing || CImGui.DestroyContext(context)
                finally
                    GLFW.DestroyWindow(window)
                end
            end
        end
    end
    return
end

end

"""
    run_gui(renderer::Renderer)

Open a native dashboard window and draw the renderer until the window closes.
Call this from the application's GUI task; it requires an available display and
OpenGL context. Saturation event producers may update the renderer concurrently.
"""
run_gui(r::Renderer) = _run_gui(r, nothing)

end # module DaggerImGuiDash
