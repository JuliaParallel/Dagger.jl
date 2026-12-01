mpi_elide_gpu_scalar() = 7
mpi_elide_gpu_host() = ones(Float32, 4)

function test_owner_elision_gpu(gpu_scope)
    old_uniform = Dagger.CHECK_UNIFORMITY[]
    old_elision = Dagger.ELIDE_FOREIGN_TASKS[]
    Dagger.check_uniformity!(false)
    Dagger.elide_foreign_tasks!(true)
    try
        for (f, T) in ((mpi_elide_gpu_scalar, Int), (mpi_elide_gpu_host, Vector{Float32}))
            task = Dagger.@spawn scope=gpu_scope return_type=T f()
            @test task.stub === nothing
            @test task.owner < 0
            chunk = fetch(task; raw=true)
            @test chunk.chunktype === T
            @test Dagger.memory_space(chunk).innerSpace isa Dagger.CPURAMMemorySpace
            stamp = hash((chunk.chunktype, Dagger.memory_space(chunk)))
            @test allequal(MPI.Allgather(stamp, MPI.COMM_WORLD))
            @test fetch(task) == (T === Int ? 7 : ones(Float32, 4))
        end
    finally
        Dagger.elide_foreign_tasks!(old_elision)
        Dagger.check_uniformity!(old_uniform)
    end
end
