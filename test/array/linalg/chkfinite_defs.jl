# Shared checked-LU finiteness regressions for CPU/GPU × Distributed/MPI.
# Call inside the compute scope being tested; the host-built tiles must move
# into that scope before their finiteness checks run.
function test_checked_lu_nonfinite(::Type{T}=Float64; assignment=:arbitrary) where T
    A = Matrix{T}(I, 32, 32)
    @test LinearAlgebra.LAPACK.chkfinite(DArray(A, Blocks(16, 16), assignment))
    for value in (T(NaN), T(Inf))
        B = copy(A)
        B[24, 3] = value
        bad = DArray(B, Blocks(16, 16), assignment)
        for check in (LinearAlgebra.LAPACK.chkfinite, X -> lu(X, NoPivot()))
            err = try
                check(bad)
                nothing
            catch ex
                ex
            end
            @test err isa Dagger.DTaskFailedException
            # Unsupported device operations must not masquerade as a passing
            # non-finite test: the failure must actually report Inf/NaN.
            @test occursin(r"Inf|NaN", sprint(showerror, err))
        end
    end
end
