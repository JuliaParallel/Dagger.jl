# Datadeps arguments whose aliasing describes no memory must each reach their
# task with their own value, both on the rank that created them and on another
# rank. The bodies are shared with test/datadeps.jl; see test/noaliasing_defs.jl.

include(joinpath(@__DIR__, "..", "noaliasing_defs.jl"))

@testset "NoAliasing Arguments" begin
    # Two values per rank, so that distinct values meet in one memory space.
    owner(i) = (i - 1) % nranks
    on(r) = Dagger.scope(mpi_rank=r)
    nvals = 2 * nranks
    @testset "$(nameof(mk)), hierarchical=$hierarchical" for mk in (noalias_val, noalias_wrap), hierarchical in (false, true)
        @testset "write access is rejected" begin
            test_noaliasing_write_rejected(; mk, hierarchical, scope=on(0))
        end
        mk === noalias_val && @testset "write access to an immutable isbits field is rejected" begin
            test_immutable_field_write_rejected(; hierarchical, scope=on(0))
        end
        @testset "in place" begin
            test_noaliasing_args(; mk, hierarchical, nvals,
                                 src_scope=i->on(owner(i)),
                                 dst_scope=i->on(owner(i)))
        end
        if nranks > 1
            @testset "across ranks" begin
                test_noaliasing_args(; mk, hierarchical, nvals,
                                     src_scope=i->on(owner(i)),
                                     dst_scope=i->on((owner(i) + 1) % nranks))
            end
        end
    end
    if nranks > 1
        @testset "passed by value across ranks, hierarchical=$hierarchical" for hierarchical in (false, true)
            test_noaliasing_by_value(; hierarchical, src_scope=on(0), dst_scope=on(1))
        end
        @testset "unkeyed copies are freed, hierarchical=$hierarchical" for hierarchical in (false, true)
            # MPI's slot transfer returns a `Chunk`, which `libc_backed` leaves
            # as it is, so its copies are not Libc-backed.
            test_noaliasing_copy_freed(; hierarchical, freeable=false, src_scope=on(0), dst_scope=on(1))
            test_noaliasing_copy_freed(; hierarchical, freeable=false, src_scope=on(0), dst_scope=on(1),
                                      mk=noalias_view_tiles, reader=noalias_view_keep!)
            test_noaliasing_returns(; hierarchical, src_scope=on(0), dst_scope=on(1))
        end
    end
end
