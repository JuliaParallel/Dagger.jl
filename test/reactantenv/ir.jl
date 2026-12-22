@testset "Datadeps MLIR dialect" begin
    if !Dagger.datadeps_mlir_available()
        @test_skip Dagger.datadeps_mlir_available()
    else
        A = zeros(4)
        scope = Dagger.AnyScope()
        ir = Dagger.datadeps_ir() do
            writer = Dagger.@spawn scope=scope fill!(Out(A), 1.0)
            reader = Dagger.@spawn syncdeps=Set([Dagger.ThunkSyncdep(writer)]) tuple(In(A), writer)
            independent = Dagger.@spawn identity(3)
            Dagger.@spawn tuple(reader, independent)
        end
        text = Dagger.datadeps_mlir(ir)
        @test A == zeros(4)

        ext = Base.get_extension(Dagger, :ReactantExt)
        mlir = Reactant.MLIR.IR
        outer_ctx = mlir.current_context(; throw_error=false)
        ext.with_datadeps_mlir_context() do
            @test !mlir.allow_unregistered_dialects()
            @test mlir.is_registered("dagger.task")
            graph = parse(mlir.Module, text)
            try
                ctx = mlir.current_context()
                Reactant.MLIR.IR.@with_block mlir.body(graph) begin
                    @test text == Dagger.datadeps_mlir(ir)
                    @test mlir.current_context() === ctx
                    @test mlir.current_block() == mlir.body(graph)
                end
                @test mlir.verify(mlir.Operation(graph))
                ops = collect(mlir.body(graph))
                @test length(ops) == 4
                @test all(op -> mlir.name(op) == "dagger.task", ops)
                by_id = Dict(Int64(mlir.getattr(op, "task_id")) => op for op in ops)
                @test sort!(collect(keys(by_id))) == collect(1:4)
                for id in eachindex(ir.tasks)
                    op = by_id[id]
                    @test mlir.operands(op) == [mlir.result(by_id[p]) for p in Dagger.inneighbors(ir.dag, id)]
                    @test Bool(mlir.getattr(op, "barrier")) == ir.barriers[id]
                end
                @test mlir.noperands(by_id[4]) == 2
                @test Bool(mlir.getattr(by_id[4], "barrier"))
                # Reactant's Attribute iterator in 0.2.314 passes one-based
                # Julia indices to the zero-based dense-array C API.
                first_id = parse(mlir.Attribute, "array<i64: 1>")
                @test mlir.getattr(by_id[2], "alias_deps") == first_id
                @test mlir.getattr(by_id[2], "sync_deps") == first_id
                @test mlir.getattr(by_id[2], "value_deps") == first_id
                @test mlir.getattr(by_id[1], "writes") == first_id
                @test mlir.getattr(by_id[2], "reads") == first_id
                @test String(mlir.getattr(by_id[1], "scope")) == sprint(show, scope)
                @test mlir.getattr(by_id[1], "affinity") !== nothing
            finally
                mlir.dispose(graph)
            end

            # Keep the SSA types consistent so IRDL itself rejects the graph.
            diagnostics = String[]
            handler = mlir.attach_diagnostic_handler!() do diagnostic
                push!(diagnostics, sprint(show, diagnostic))
                return true
            end
            try
                invalid = replace(text, "!dagger.token" => "i32")
                raw = Reactant.MLIR.API.mlirModuleCreateParse(mlir.current_context(), invalid)
                @test raw.ptr == C_NULL
                raw.ptr == C_NULL || mlir.dispose(mlir.Module(raw))
                @test any(d -> occursin("i32", d), diagnostics)
            finally
                mlir.detach_diagnostic_handler!(handler)
            end
        end
        @test mlir.current_context(; throw_error=false) === outer_ctx
    end
end
