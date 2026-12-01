using CondaPkg
CondaPkg.add("numpy")

using PythonCall
np = pyimport("numpy")

# Restart scheduler to see new methods
Dagger.cancel!(;halt_sch=true)

@testset "spawn" begin
    a = np.array([1, 2, 3])

    t = Dagger.@spawn np.sum(a)
    result = fetch(t)
    @test result isa Py
    @test pyconvert(Int, result) == 6

    b = np.array([4, 5, 6])

    t = Dagger.@spawn np.add(a, b)
    result = fetch(t)
    @test result isa Py
    @test pyconvert(Array, result) == [5, 7, 9]

    t2 = Dagger.@spawn np.add(t, b)
    result = fetch(t2)
    @test result isa Py
    @test pyconvert(Array, result) == [9, 12, 15]
end

@testset "Python execution from CPU work stealing" begin
    # The scheduler may steal Python work onto a CPU processor even though
    # direct Python placement prefers PythonProcessor. Exercise that dispatch
    # from a real Dagger task, with its normal TLS and profiling state.
    function execute_python_on_cpu(f, args...; kwargs...)
        Dagger.execute!(Dagger.task_processor(), f, args...; kwargs...)
    end
    cpu_procs = [p for p in Dagger.get_processors(Dagger.OSProc()) if p isa Dagger.ThreadProc]
    builtins = pyimport("builtins")
    for proc in cpu_procs
        result = fetch(Dagger.@spawn scope=Dagger.ExactScope(proc) execute_python_on_cpu(builtins.sum, [1, 2, 3]))
        @test result isa Py
        @test pyconvert(Int, result) == 6
        result = fetch(Dagger.@spawn scope=Dagger.ExactScope(proc) execute_python_on_cpu(builtins.sorted, [1, 3, 2]; reverse=true))
        @test pyconvert(String, pyrepr(result)) == "[3, 2, 1]"
        @test_throws Dagger.DTaskFailedException fetch(Dagger.@spawn scope=Dagger.ExactScope(proc) execute_python_on_cpu(builtins.int, "invalid integer"))
    end
    tasks = [Dagger.@spawn scope=Dagger.ExactScope(cpu_procs[mod1(i, length(cpu_procs))]) execute_python_on_cpu(builtins.sum, [i, i + 1]) for i in 1:24]
    @test pyconvert.(Int, fetch.(tasks)) == [2i + 1 for i in 1:24]
    @test_throws Dagger.DTaskFailedException fetch(Dagger.@spawn builtins.int("invalid integer"))
end
