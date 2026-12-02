struct HandoffDisplayError <: Exception end
Base.showerror(::IO, ::HandoffDisplayError) = error("producer exception display failed")

# Exercise the same handoff contract on WORLD and on a registered subgroup.
function test_mpi_handoff(handoff, comm)
    me, P = MPI.Comm_rank(comm), MPI.Comm_size(comm)
    @testset "owner metadata and collective handoff failures" begin
        chunks = handoff(AbstractVector) do
            value = iseven(me) ? fill(Float32(me + 1), me + 2) : fill(Float64(me + 1), me + 2)
            procs = sort!([p for p in Dagger.get_processors(MPIExt.MPIOSProc(MPI.COMM_SELF, 0))
                           if p.innerProc isa Dagger.ThreadProc]; by=p -> p.innerProc.tid)
            proc = procs[mod(me, length(procs)) + 1]
            c = fetch(Dagger.@spawn(scope=Dagger.ExactScope(proc), identity(value)); raw=true)
            # Make the result's location restriction visible in the handoff metadata.
            scope = Dagger.ExactScope(c.processor)
            Dagger.Chunk{Dagger.chunktype(c),typeof(c.handle),typeof(c.processor),typeof(scope),typeof(c.space)}(
                Dagger.chunktype(c), c.domain, c.handle, c.processor, scope, c.space)
        end
        @test Dagger.chunktype.(chunks) == [iseven(r) ? Vector{Float32} : Vector{Float64} for r in 0:P-1]
        owner_tids = MPI.Allgather(chunks[me+1].processor.innerProc.tid, comm)
        for r in 0:P-1
            c = chunks[r+1]
            @test c.processor.innerProc.tid == owner_tids[r+1]
            @test c.domain == Dagger.domain(fill(r + 1, r + 2))
            @test c.handle.size == sizeof(fill(r + 1, r + 2)) ÷ (iseven(r) ? 2 : 1)
            @test c.processor.comm == comm && c.processor.rank == r
            @test c.space.comm == comm && c.space.rank == r
            @test c.scope.processor.comm == comm && c.scope.processor.rank == r
            @test fetch(c) == fill(r + 1, r + 2)
        end
        opaque = handoff(Int) do
            c = fetch(Dagger.@spawn(identity(me + 1)); raw=true)
            Dagger.Chunk{Any,typeof(c.handle),typeof(c.processor),typeof(c.scope),typeof(c.space)}(
                Any, c.domain, c.handle, c.processor, c.scope, c.space)
        end
        @test all(c -> Dagger.chunktype(c) == Int, opaque)
        @test fetch.(opaque) == collect(1:P)
        for failure in (:producer, :type, :foreign, :opaque, :display)
            msg = try
                handoff(Int) do
                    if me == 0
                        failure === :producer && error("asymmetric producer failure")
                        failure === :display && throw(HandoffDisplayError())
                        failure === :type && return "wrong type"
                        if failure === :foreign
                            # A world chunk cannot be relabelled as a rank-local result.
                            return chunks[1]
                        end
                        c = fetch(Dagger.@spawn(identity("opaque wrong type")); raw=true)
                        return Dagger.Chunk{Any,typeof(c.handle),typeof(c.processor),typeof(c.scope),typeof(c.space)}(
                            Any, c.domain, c.handle, c.processor, c.scope, c.space)
                    end
                    1
                end
                "no error"
            catch e
                sprint(showerror, e)
            end
            @test occursin("producer rank 0 failed", msg)
            @test all(==(hash(msg)), MPI.Allgather(hash(msg), comm))
        end
        # Every rank has drained every status before normal planning resumes.
        @test all(c -> c.handle.comm == comm, chunks)
    end
end
