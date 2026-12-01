@testset "Unchecked row-pivoted LU reports singularity" begin
    proc = first(filter(p -> p isa Dagger.ThreadProc, Dagger.get_processors(Dagger.OSProc())))
    Dagger.with_options(;scope=Dagger.ExactScope(proc)) do
        for T in (Float64, ComplexF64)
            cases = [(Matrix(Diagonal(T.(d))), info) for (d,info) in
                     (([0,0],1), ([1,0],2), ([0,1],1), ([1,2,0,4],3))]
            append!(cases, [(T[1 2; 2 4],2), (T[0 1; 0 2],1),
                            (T[1 0 2 0; 0 1 0 2; 2 0 4 0; 0 2 0 4],3)])
            for (A, expected) in cases
                DA = distribute(copy(A), Blocks(2,2))
                factor = lu(DA, RowMaximum(); check=false)
                @test factor.info == expected
                @test !issuccess(factor)
                @test all(isfinite, collect(factor.factors))
                plain = LU(collect(factor.factors), collect(factor.ipiv), factor.info)
                @test plain.L * plain.U ≈ A[plain.p,:]
            end
            A = Matrix(Diagonal(T[1e-30,2e-30]))
            factor = lu(distribute(A,Blocks(2,2)),RowMaximum();check=false)
            @test factor.info == 0
            @test issuccess(factor)
            error = try
                lu(distribute(zeros(T,2,2),Blocks(2,2)),RowMaximum();check=true)
                nothing
            catch ex
                ex
            end
            @test Dagger.Sch.unwrap_nested_exception(error) isa SingularException
        end
    end
end
