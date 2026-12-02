# These wrappers provide ordinary movement/span hooks. The second additionally
# registers the header/children protocol required for storage-sharing wrappers.
@everywhere begin
    struct LeafMetadataBox
        id
        data
    end
    struct RewrappedMetadataBox
        id::Int
        data
    end
    Dagger.find_object_holding_ptr(x::Union{LeafMetadataBox,RewrappedMetadataBox}, ::UInt64) = x.data
    function Dagger.move!(dep_mod, to_space::Dagger.MemorySpace,
                          from_space::Dagger.MemorySpace, to::T, from::T) where {T<:Union{LeafMetadataBox,RewrappedMetadataBox}}
        copyto!(dep_mod(to.data), dep_mod(from.data))
        return
    end
    Dagger.move_rewrap_parts(x::RewrappedMetadataBox) = ((x.data,), x.id)
    Dagger.move_rewrap_build(::Type{RewrappedMetadataBox}, (data,), id) =
        RewrappedMetadataBox(id, data)
    Dagger.move_rewrap_child_types(::Type{RewrappedMetadataBox}) = (Vector{Float64},)
    Dagger.move_rewrap_header_mode(::Type{RewrappedMetadataBox}) = :broadcast
    Dagger.move_rewrap_result_type(::Type{RewrappedMetadataBox}, _, _) = RewrappedMetadataBox
    metadata_box_write!(x) = (x.data .+= 1; nothing)
    metadata_box_read(x) = (x.id, sum(x.data))
end

@testset "Aliased leaves retain metadata or request wrapper hooks" begin
    @test !Dagger.slot_metadata_needs_check(Vector{Float64})
    @test !Dagger.slot_metadata_needs_check(Transpose{Float64,Matrix{Float64}})
    @test Dagger.slot_metadata_needs_check(LeafMetadataBox)
    @test !Dagger.slot_metadata_needs_check(RewrappedMetadataBox)
    @test Dagger.leaf_metadata_equal(LeafMetadataBox(1, [0.0]), LeafMetadataBox(1, [2.0]))
    @test !Dagger.leaf_metadata_equal(LeafMetadataBox(1, [0.0]), LeafMetadataBox(2, [0.0]))
    @test Dagger.leaf_metadata_equal(Float64, Float64)
    @test !Dagger.leaf_metadata_equal(Float64, Int)
    @test !Dagger.leaf_metadata_equal(:left, :right)
    @test !Dagger.leaf_metadata_equal(LeafMetadataBox(Float64, [0.0]), LeafMetadataBox(Int, [0.0]))
    # Match the span contract even for zero-sized views and triangular tiles.
    for A in (zeros(0,0), zeros(0,2), zeros(2,0), ones(3,3))
        for value in (A, view(A,:,:), Diagonal(diag(A)))
            ainfo = Dagger.aliasing(value)
            @test Dagger.aliasing_has_memory(ainfo) == !isempty(Dagger.memory_spans(ainfo))
        end
        if size(A,1) == size(A,2)
            for value in (UpperTriangular(A), UnitUpperTriangular(A))
                ainfo = Dagger.aliasing(value)
                @test Dagger.aliasing_has_memory(ainfo) == !isempty(Dagger.memory_spans(ainfo))
            end
        end
    end
    if length(procs()) > 1
        worker = first(workers())
        for hierarchical in (false, true)
            for (Box, id) in ((LeafMetadataBox, 1), (RewrappedMetadataBox, 2))
                data = zeros(4)
                a, b = Box(1, data), Box(id, data)
                result = Dagger.spawn_datadeps(; hierarchical) do
                    Dagger.@spawn scope=Dagger.scope(;worker) metadata_box_write!(InOut(a))
                    Dagger.@spawn scope=Dagger.scope(;worker) metadata_box_read(In(b))
                end
                @test fetch(result) == (id, 4.0)
                @test data == ones(4)
            end
            for (first_header, second_header) in ((1, 2), (Float64, Int), (:left, :right))
            data = zeros(4)
            a, b = LeafMetadataBox(first_header, data), LeafMetadataBox(second_header, data)
            err = try
                Dagger.spawn_datadeps(; hierarchical) do
                    Dagger.@spawn scope=Dagger.scope(;worker) metadata_box_write!(InOut(a))
                    Dagger.@spawn scope=Dagger.scope(;worker) metadata_box_read(In(b))
                end
                nothing
            catch ex
                ex
            end
            @test err !== nothing
            @test occursin("move_rewrap_parts", sprint(showerror, err))
            end
        end
    else
        @test_skip false
    end
end

@testset "Planning failure publishes the accepted prefix" begin
    if length(procs()) > 1
        worker_scope = Dagger.scope(worker=first(workers()))
        for hierarchical in (false, true), launch_wait in (false, true), sync in (false, true)
            earlier = zeros(3)
            data = zeros(4)
            accepted = LeafMetadataBox(1, data)
            rejected = LeafMetadataBox(2, data)
            Dagger.spawn_datadeps(; hierarchical=false, sync=false) do
                Dagger.@spawn scope=worker_scope fill!(InOut(earlier), 7)
            end
            err = try
                Dagger.spawn_datadeps(; hierarchical, launch_wait, sync) do
                    Dagger.@spawn scope=worker_scope metadata_box_write!(InOut(accepted))
                    Dagger.@spawn scope=worker_scope metadata_box_read(In(rejected))
                end
                nothing
            catch ex
                ex
            end
            @test err !== nothing && occursin("move_rewrap_parts", sprint(showerror, err))
            @test !(err isa CompositeException)
            if !sync
                if launch_wait
                    Dagger.synchronize()
                else
                    # An intervening planner must start with a clean epoch.
                    Dagger.spawn_datadeps(() -> nothing)
                end
            end
            @test earlier == fill(7, 3)
            @test data == ones(4)
            @test Dagger.issynchronized()
            Dagger.spawn_datadeps(; hierarchical) do
                Dagger.@spawn scope=worker_scope fill!(InOut(data), 3)
            end
            @test data == fill(3, 4)
        end
    else
        @test_skip false
    end
end
