# This also runs when MPIExt was loaded from source in each rank. A local
# DataType's hash is not a logical wire identity in that configuration.
@testset "MPI logical identities are rank-uniform" begin
    p = MPIExt.MPIProcessor(Dagger.ThreadProc(1, (Threads.nthreads(:interactive) + 1)), comm, 0)
    @test Dagger.check_uniform(p)
    @test Dagger.check_uniform(MPIExt.MPIOSProc(comm, 0))
    chunk = Dagger.tochunk(zeros(2))
    for x in (chunk.handle, chunk.handle.id, Dagger.memory_space(chunk), chunk,
              Dagger.ArgumentWrapper(chunk, identity)), seed in (UInt(0), UInt(0x1234))
        hashes = MPI.Allgather(hash(x, seed), comm)
        @test all(==(first(hashes)), hashes)
    end
    @test hash(Dagger.CPURAMMemorySpace(1), UInt(0x1234)) !=
          hash(Dagger.CPURAMMemorySpace(2), UInt(0x1234))
    if nranks > 1
        # A logical difference must still fail on every rank.
        different = MPIExt.MPIProcessor(Dagger.ThreadProc(1, (Threads.nthreads(:interactive) + 1) + rank), comm, 0)
        @test_throws ArgumentError Dagger.check_uniform(different)
    end
end
