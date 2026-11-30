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
    result = CImGui.render(context; window_title="DaggerImGuiDash") do
        render_window!(r)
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

frames = 0
CLEAR_COLOR = Cfloat[0.45, 0.55, 0.60, 1.00]

glsl_version = 130

# setup GLFW error callback
#? error_callback(err::GLFW.GLFWError) = @error "GLFW ERROR: code $(err.code) msg: $(err.description)"
#? GLFW.SetErrorCallback(error_callback)

# create window
window = GLFW.Window(;name="DaggerImGuiDash", windowhints=[], contexthints=[
    (GLFW.CONTEXT_VERSION_MAJOR, 2),
    (GLFW.CONTEXT_VERSION_MINOR, 0),
])
GLFW.MakeContextCurrent(window)
GLFW.SwapInterval(1)  # enable vsync

# setup Dear ImGui context
ctx = CImGui.CreateContext()

# setup Dear ImGui style
CImGui.StyleColorsDark()

# load Fonts
fonts = unsafe_load(CImGui.GetIO().Fonts)
CImGui.AddFontDefault(fonts)

# setup Platform/Renderer bindings
glfw_ctx = ImGuiGLFWBackend.create_context(window.handle, install_callbacks = true)
ImGuiGLFWBackend.init(glfw_ctx)
opengl_ctx = OpenGLBackend.create_context(glsl_version)
OpenGLBackend.init(opengl_ctx)

try
    while GLFW.WindowShouldClose(window) == 0
        GLFW.PollEvents()
        # start the Dear ImGui frame
        OpenGLBackend.new_frame(opengl_ctx) #ImGui_ImplOpenGL3_NewFrame()
        ImGuiGLFWBackend.new_frame(glfw_ctx) #ImGui_ImplGlfw_NewFrame()
        CImGui.NewFrame()

        render_window!(r)

        # rendering
        CImGui.Render()
        GLFW.MakeContextCurrent(window)

        display_w, display_h = GLFW.GetFramebufferSize(window)

        glViewport(0, 0, display_w, display_h)
        glClearColor(CLEAR_COLOR...)
        glClear(GL_COLOR_BUFFER_BIT)
        OpenGLBackend.render(opengl_ctx) #ImGui_ImplOpenGL3_RenderDrawData(CImGui.GetDrawData())

        GLFW.MakeContextCurrent(window)
        GLFW.SwapBuffers(window)

        # Let background tasks run
        yield()
        frames += 1
        frame_limit !== nothing && frames >= frame_limit && break
    end
catch e
    @error "Error in renderloop!" exception=e
    Base.show_backtrace(stderr, catch_backtrace())
finally
    OpenGLBackend.shutdown(opengl_ctx) #ImGui_ImplOpenGL3_Shutdown()
    ImGuiGLFWBackend.shutdown(glfw_ctx) #ImGui_ImplGlfw_Shutdown()
    CImGui.DestroyContext(ctx)
    GLFW.DestroyWindow(window)
end

end # function run_gui()

end

"""
    run_gui(renderer::Renderer)

Open a native dashboard window and draw the renderer until the window closes.
Call this from the application's GUI task; it requires an available display and
OpenGL context. Saturation event producers may update the renderer concurrently.
"""
run_gui(r::Renderer) = _run_gui(r, nothing)

end # module DaggerImGuiDash
