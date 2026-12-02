# This also runs when MPIExt was loaded from source in each rank. A local
# DataType's hash is not a logical wire identity in that configuration.
@testset "MPI logical identities are rank-uniform" begin
    p = MPIExt.MPIProcessor(Dagger.ThreadProc(1, Dagger.first_default_tid()), comm, 0)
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
        different = MPIExt.MPIProcessor(Dagger.ThreadProc(1, Dagger.first_default_tid() + rank), comm, 0)
        @test_throws ArgumentError Dagger.check_uniform(different)
    end
end

module MPIIdentityTypeA
    struct SameName{T} end
end
module MPIIdentityTypeB
    struct SameName{T} end
end

@testset "MPI type diagnostics preserve modules and parameters" begin
    @test Dagger.check_uniform(MPIIdentityTypeA.SameName{Int})
    @test Dagger.check_uniform(MPIIdentityTypeB.SameName{Int})
    if nranks > 1
        different_module = rank == 0 ? MPIIdentityTypeA.SameName{Int} : MPIIdentityTypeB.SameName{Int}
        @test_throws ArgumentError Dagger.check_uniform(different_module)
        different_parameter = rank == 0 ? MPIIdentityTypeA.SameName{Int} : MPIIdentityTypeA.SameName{Float64}
        @test_throws ArgumentError Dagger.check_uniform(different_parameter)
    end
end

@testset "MPI memoryless aliasing keys are stable" begin
    empty_ainfo = Dagger.CombinedAliasing(Dagger.AbstractAliasing[])
    nested = Dagger.CombinedAliasing(Dagger.AbstractAliasing[Dagger.NoAliasing(), empty_ainfo])
    for x in (Dagger.NoAliasing(), empty_ainfo, nested, Dagger.AliasingWrapper(nested)), seed in (UInt(0), UInt(0x1234))
        hashes = MPI.Allgather(hash(x, seed), comm)
        @test all(==(first(hashes)), hashes)
    end
    @test hash(Dagger.NoAliasing()) != hash(Dagger.UnknownAliasing())
end

@testset "MPI contiguous span identities are stable" begin
    space = Dagger.CPURAMMemorySpace(0)
    ptr = Dagger.RemotePtr{Cvoid}(UInt(0x1234), space)
    span = Dagger.MemorySpan(ptr, 64)
    ainfo = Dagger.ContiguousAliasing(span)
    for x in (ptr, span, ainfo, Dagger.AliasingWrapper(ainfo)), seed in (UInt(0), UInt(0x1234))
        hashes = MPI.Allgather(hash(x, seed), comm)
        @test all(==(first(hashes)), hashes)
    end
    @test hash(ptr) != hash(ptr + 1)
    @test hash(ptr) != hash(Dagger.RemotePtr{Cvoid}(ptr.addr, Dagger.CPURAMMemorySpace(1)))
    @test hash(span) != hash(Dagger.MemorySpan(ptr, 65))
end

@testset "MPI built-in alias and remainder identities are stable" begin
    space = Dagger.CPURAMMemorySpace(0)
    ptr = Dagger.RemotePtr{Cvoid}(UInt(0x1234), space)
    span = Dagger.MemorySpan(ptr, 64)
    local_span = Dagger.LocalMemorySpan(span)
    object = Dagger.ObjectAliasing(ptr, 64)
    field = Dagger.FieldAliasing(Dagger.CombinedAliasing(Dagger.AbstractAliasing[object]))
    strided(::Type{T}) where T = Dagger.StridedAliasing{T,1,typeof(space)}(ptr, ptr, (1:4,), (4,), (2,))
    triangular(::Type{T}) where T = Dagger.TriangularAliasing{T,typeof(space)}(ptr, 4, true, true)
    diagonal(::Type{T}) where T = Dagger.DiagonalAliasing{T,typeof(space)}(ptr, 4)
    pairs = [(local_span, local_span)]
    remainder = Dagger.RemainderAliasing(space, pairs, Dagger.AliasingWrapper[], Set{Dagger.ThunkSyncdep}())
    shapes = (Dagger.UnknownAliasing(), object, field, strided(Float32), triangular(Float32),
              diagonal(Float32), strided(MPIIdentityTypeA.SameName{Int}),
              Dagger.CopyKey(1), local_span, Dagger.ManyMemorySpan((local_span, local_span)),
              remainder, Dagger.MultiRemainderAliasing([remainder]))
    for x in shapes, seed in (UInt(0), UInt(0x1234))
        hashes = MPI.Allgather(hash(x, seed), comm)
        @test all(==(first(hashes)), hashes)
        if x isa Dagger.AbstractAliasing
            wrapped_hashes = MPI.Allgather(hash(Dagger.AliasingWrapper(x), seed), comm)
            @test all(==(first(wrapped_hashes)), wrapped_hashes)
        end
    end
    for shape in (strided, triangular, diagonal)
        @test hash(shape(Int32)) != hash(shape(Float32))
        @test Dagger.AliasingWrapper(shape(Int32)) != Dagger.AliasingWrapper(shape(Float32))
        @test hash(shape(MPIIdentityTypeA.SameName{Int})) != hash(shape(MPIIdentityTypeB.SameName{Int}))
        @test hash(shape(MPIIdentityTypeA.SameName{Int})) != hash(shape(MPIIdentityTypeA.SameName{Float64}))
    end
    # Remainder equality intentionally compares spans alone.
    other_metadata = Dagger.RemainderAliasing(Dagger.CPURAMMemorySpace(1), copy(pairs),
                                             Dagger.AliasingWrapper[], Set{Dagger.ThunkSyncdep}())
    @test remainder == other_metadata
    @test hash(remainder) == hash(other_metadata)
    Dagger.aliasing_element_tag(Float32)
    @test (@inferred Dagger.aliasing_element_tag(Float32)) isa UInt
    @test (@allocated Dagger.aliasing_element_tag(Float32)) == 0
end
