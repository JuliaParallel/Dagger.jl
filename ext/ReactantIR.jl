# The logical graph uses completion tokens. Task bodies and external
# dependencies remain in Dagger, represented here only by their annotations.
const IR = Reactant.MLIR.IR
const MLIR_API = Reactant.MLIR.API

const DATADEPS_IRDL = """
module {
  irdl.dialect @dagger {
    irdl.type @token {}
    irdl.operation @task {
      %token = irdl.parametric @dagger::@token<>
      irdl.operands(deps: variadic %token)
      irdl.results(done: %token)
    }
  }
}
"""

function has_irdl_loader()
    # Reactant's Julia bindings and its native library may be from different
    # compatible releases. Both need to provide the IRDL entry points.
    isdefined(MLIR_API, :Reactant_jll) && isdefined(MLIR_API, :Libdl) || return false
    jll = MLIR_API.Reactant_jll
    isdefined(jll, :libReactantExtra_handle) || return false
    handle = jll.libReactantExtra_handle
    handle == C_NULL && return false
    for sym in (:mlirGetDialectHandle__irdl__, :mlirLoadIRDLDialects)
        isdefined(MLIR_API, sym) || return false
        MLIR_API.Libdl.dlsym_e(handle, sym) == C_NULL && return false
    end
    return true
end

function register_datadeps_dialect!()
    IR.load_dialect!(IR.DialectHandle(:irdl))
    raw_schema = MLIR_API.mlirModuleCreateParse(IR.current_context(), DATADEPS_IRDL)
    raw_schema.ptr == C_NULL && error("Could not parse the Datadeps IRDL schema")
    schema = IR.Module(raw_schema)
    try
        IR.verify(IR.Operation(schema)) || error("Invalid Datadeps IRDL schema")
        result = IR.LogicalResult(MLIR_API.mlirLoadIRDLDialects(schema))
        IR.issuccess(result) || error("Could not register the Datadeps dialect")
    finally
        IR.dispose(schema)
    end
    return nothing
end

function with_datadeps_mlir_context(f)
    Dagger.datadeps_mlir_available() ||
        throw(ArgumentError("The loaded Reactant version does not expose the MLIR IRDL loader"))
    ctx = Reactant.ReactantContext()
    try
        return IR.@with_context ctx begin
            register_datadeps_dialect!()
            f()
        end
    finally
        IR.dispose(ctx)
    end
end

function datadeps_task_attributes(ir, id, regions)
    meta = ir.tasks[id]
    reads = Int64[]
    writes = Int64[]
    for dep in meta.deps
        ainfo = get(ir.arg_to_ainfo, dep.arg_w, nothing)
        ainfo === nothing && continue
        Dagger.aliasing_has_memory(ainfo) || continue
        # IDs identify equal alias descriptions, including when two arguments
        # describe the same memory. Distinct IDs may still overlap.
        region = get!(regions, ainfo, length(regions) + 1)
        dep.readdep && push!(reads, region)
        dep.writedep && push!(writes, region)
    end
    attrs = IR.NamedAttribute[
        IR.NamedAttribute("task_id", IR.Attribute(Int64(id))),
        IR.NamedAttribute("value_deps", IR.Attribute(Int64.(meta.value_deps))),
        IR.NamedAttribute("sync_deps", IR.Attribute(Int64.(ir.syncdeps[id]))),
        IR.NamedAttribute("alias_deps", IR.Attribute(Int64.(Dagger.inneighbors(ir.alias_dag, id)))),
        IR.NamedAttribute("reads", IR.Attribute(sort!(unique!(reads)))),
        IR.NamedAttribute("writes", IR.Attribute(sort!(unique!(writes)))),
        IR.NamedAttribute("barrier", IR.Attribute(ir.barriers[id])),
    ]

    options = meta.pair.spec.options
    requested_scope = @something(options.compute_scope, options.scope, Dagger.DefaultScope())
    push!(attrs, IR.NamedAttribute("scope", IR.Attribute(sprint(show, requested_scope))))
    if meta.arg_chunk !== nothing
        owner = Dagger.partition_affinity_id(Dagger.memory_space(meta.arg_chunk))
        push!(attrs, IR.NamedAttribute("affinity", IR.Attribute(Int64(owner))))
    end
    return attrs
end

function Dagger.datadeps_mlir(ir::Dagger.DataDepsIR)
    return with_datadeps_mlir_context() do
        graph = IR.Module()
        try
            token = parse(IR.Type, "!dagger.token")
            done = Vector{IR.Value}(undef, length(ir.tasks))
            regions = Dict{Dagger.AliasingWrapper,Int}()
            IR.@with_block IR.body(graph) begin
                for id in Dagger.topological_sort_by_dfs(ir.dag)
                    op = IR.create_operation("dagger.task", IR.Location();
                        operands=done[Dagger.inneighbors(ir.dag, id)],
                        results=[token],
                        attributes=datadeps_task_attributes(ir, id, regions))
                    done[id] = IR.result(op)
                end
            end
            IR.verify(IR.Operation(graph)) || error("Invalid Datadeps MLIR graph")
            return sprint(show, graph)
        finally
            IR.dispose(graph)
        end
    end
end
