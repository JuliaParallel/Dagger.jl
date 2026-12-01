module JuMPExt

if isdefined(Base, :get_extension)
    using JuMP
else
    using ..JuMP
end

using Dagger
import Dagger: JuMPScheduler, DAGSpec, datadeps_schedule_dag_aot!,
               proc_in_scope, DefaultScope,
               _eft_runtime_ns, _milp_edge_size_bytes, _milp_transfer_time_ns,
               GREEDY_DEFAULT_RUNTIME_NS,
               ScheduleState, greedy_schedule!,
               _propagate_aot_time_util!
import Dagger.Sch
# `MetricsTracker` is folded into the `Dagger` module via a direct `include`
# (see `src/Dagger.jl`), so it is `Dagger.MetricsTracker` rather than a
# top-level package this extension could `import` on its own.
import Dagger.MetricsTracker as MT
import Graphs: nv, outdegree, edges, src, dst

# Last completed solve diagnostics for the serial research harnesses. The
# lock protects the shared tuple when independent regions plan concurrently.
const _MILP_SOLVE_INFO_LOCK = ReentrantLock()
const _LAST_MILP_SOLVE_INFO = Ref{Tuple{String,Float64}}(("NONE", NaN))

"""Reset the extension's last-solve diagnostic before a benchmark cell."""
function _reset_milp_solve_info!()
    lock(_MILP_SOLVE_INFO_LOCK) do
        _LAST_MILP_SOLVE_INFO[] = ("NONE", NaN)
    end
    return
end
"""Read the last solve's termination status and incumbent objective, if any."""
function _read_milp_solve_info()
    return lock(_MILP_SOLVE_INFO_LOCK) do
        _LAST_MILP_SOLVE_INFO[]
    end
end
"""Publish one completed solve; absent incumbents have a NaN objective."""
function _record_milp_solve_info!(status, objective::Float64)
    lock(_MILP_SOLVE_INFO_LOCK) do
        _LAST_MILP_SOLVE_INFO[] = (string(status), objective)
    end
    return
end

"""Bound one serial schedule including each edge's worst transfer penalty."""
function _milp_time_horizon(task_times, edge_times)
    horizon = 0.0
    for k in axes(task_times, 1)
        horizon += maximum(view(task_times, k, :))
    end
    for times in values(edge_times)
        horizon += maximum(times)
    end
    return max(horizon, 1.0)
end

function _milp_compatible_procs(spec, all_procs::Vector{Dagger.Processor})
    task_scope = @something(spec.options.compute_scope, spec.options.scope, DefaultScope())
    return filter(p -> proc_in_scope(p, task_scope), all_procs)
end

# Optimality-tractability ceiling on the assignment variable count. Above
# this boundary, MILP no longer returns proven-optimal solutions within
# the wall-clock budget (`sched.time_limit_sec`) and JuMPScheduler's role
# as an *exact* MILP reference no longer holds — it would return
# `MOI.TIME_LIMIT` status with a time-truncated incumbent rather than a
# proven `MOI.OPTIMAL`. Reporting truncated incumbents as "exact MILP" in
# the paper's Table 1 would misrepresent the comparison.
#
# Empirical basis: at n_tasks × nprocs = 6,144 (matmul nt=4, K=64 × 96
# procs) with `time_limit_sec = 120s`, HiGHS returns at ~125s wall clock
# with TIME_LIMIT status. Larger problems within the current budget are
# consistently time-truncated. `JUMP_MAX_ASSIGNMENT_VARS = 10_000` marks
# the boundary above which MILP is not competitive on optimality within
# the budget; `OptimizingScheduler`'s adaptive dispatch routes past this
# boundary to heuristics that produce competitive solutions at a fraction
# of the compute. This is the standard tractability treatment used by
# V&S 2015 §5.3 and Kwok-Ahmad 1999 §4.
#
# The `SchedulingException` raised here is caught by the driver's per-cell
# exception handler (see `run_sweep` in `bench/datadeps_schedulers/driver.jl`)
# so the sweep continues with the cell logged as "MILP intractable" —
# distinct from a HiGHS process abort at K where model-setup overflows
# internal solver state, which would additionally kill the whole run.
const JUMP_MAX_ASSIGNMENT_VARS = 10_000

function Dagger.datadeps_schedule_dag_aot!(sched::JuMPScheduler, schedule, dag_spec, all_procs, all_scope)
    _reset_milp_solve_info!()
    n_tasks = nv(dag_spec.g)
    n_tasks == 0 && return

    nprocs = length(all_procs)
    n_assignment_vars = n_tasks * nprocs
    if n_assignment_vars > JUMP_MAX_ASSIGNMENT_VARS
        throw(Sch.SchedulingException(
            "JuMPScheduler: MILP beyond optimality tractability boundary " *
            "($n_tasks tasks × $nprocs processors = $n_assignment_vars assignment variables " *
            "> $JUMP_MAX_ASSIGNMENT_VARS). Above this threshold, MILP time-truncates within " *
            "the wall-clock budget (empirical: 6,144 vars hits 120s budget) and returns " *
            "incumbents rather than proven optima; JuMPScheduler's exact-MILP-reference role " *
            "no longer holds. OptimizingScheduler routes above this boundary to heuristics."))
    end

    snap = MT.snapshot(MT.global_metrics_cache())

    # Cost matrix uses the same EFT fallback as the heuristics so MILP
    # optimises against an identical cost model.
    task_times = zeros(Float64, n_tasks, nprocs)
    proc_compatible = falses(n_tasks, nprocs)
    @inbounds for k in 1:n_tasks
        spec = dag_spec.id_to_spec[k]
        compatible = _milp_compatible_procs(spec, all_procs)
        if isempty(compatible)
            throw(Sch.SchedulingException("JuMPScheduler: no compatible processor for task $k"))
        end
        for (w, proc) in enumerate(all_procs)
            if proc in compatible
                proc_compatible[k, w] = true
                task_times[k, w] = _eft_runtime_ns(spec, proc)
            else
                task_times[k, w] = Float64(GREEDY_DEFAULT_RUNTIME_NS)
            end
        end
    end

    edge_list = [(src(e), dst(e)) for e in edges(dag_spec.g)]
    γ = Dict{Tuple{Int, Int}, Matrix{Float64}}()
    for (k, l) in edge_list
        size_bytes = _milp_edge_size_bytes(dag_spec, k, l)
        mat = zeros(Float64, nprocs, nprocs)
        @inbounds for w1 in 1:nprocs, w2 in 1:nprocs
            w1 == w2 && continue
            src_space = only(Dagger.memory_spaces(all_procs[w1]))
            dst_space = only(Dagger.memory_spaces(all_procs[w2]))
            mat[w1, w2] = _milp_transfer_time_ns(snap, src_space, dst_space, size_bytes)
        end
        γ[(k, l)] = mat
    end

    # Greedy seed serves as MIP warm-start (V&S 2015 §6.1): known incumbent
    # for BB pruning, and a fallback feasible solution on time-limit truncation.
    seed_state = ScheduleState()
    greedy_schedule!(seed_state, snap, dag_spec, all_procs)

    # A serial schedule can pay both computation and every edge's transfer.
    # Include worst-case transfers so nonempty DAGs are not made infeasible by
    # a compute-only start/makespan cap. Ordinary edgeless captures keep the
    # same compute-only bound; the broader MILP/EFT model remains unchanged.
    big_m = _milp_time_horizon(task_times, γ)

    model = Model(sched.optimizer)
    JuMP.set_silent(model)
    JuMP.set_time_limit_sec(model, sched.time_limit_sec)

    @variable(model, 0 <= t[1:n_tasks] <= big_m)
    @variable(model, 0 <= t_last_end <= big_m)
    @variable(model, s[1:n_tasks, 1:nprocs], Bin)

    # Only binary values are warm-started; solver fills continuous vars via
    # LP relaxation. Matches the MIP-start protocol of HiGHS, Gurobi, CPLEX.
    @inbounds for k in 1:n_tasks
        seed_proc_idx = findfirst(==(seed_state.task_proc[k]), all_procs)
        for w in 1:nprocs
            JuMP.set_start_value(s[k, w], w == seed_proc_idx ? 1.0 : 0.0)
        end
    end

    @constraint(model, [k in 1:n_tasks], sum(s[k, :]) == 1)

    @inbounds for k in 1:n_tasks, w in 1:nprocs
        if !proc_compatible[k, w]
            @constraint(model, s[k, w] == 0)
        end
    end

    if !isempty(edge_list)
        edge_max_γ = Dict((k, l) => maximum(γ[(k, l)]) for (k, l) in edge_list)
        @variable(model, 0 <= p[(k, l) in edge_list] <= edge_max_γ[(k, l)])

        for (k, l) in edge_list
            γkl = γ[(k, l)]
            for w1 in 1:nprocs, w2 in 1:nprocs
                w1 == w2 && continue
                γkl[w1, w2] == 0 && continue    # redundant with p >= 0
                @constraint(model, p[(k, l)] >= (s[k, w1] + s[l, w2] - 1) * γkl[w1, w2])
            end

            @constraint(model,
                t[k] + sum(task_times[k, w] * s[k, w] for w in 1:nprocs) + p[(k, l)] <= t[l])
        end
    end

    for l in 1:n_tasks
        outdegree(dag_spec.g, l) == 0 || continue
        @constraint(model,
            t[l] + sum(task_times[l, w] * s[l, w] for w in 1:nprocs) <= t_last_end)
    end

    # Sequential big-M: enforces same-proc serialisation only for (k,l) pairs
    # with k < l and no direct edge (edges get precedence-with-penalty above).
    edge_set = Set(edge_list)
    for k in 1:(n_tasks - 1), l in (k + 1):n_tasks
        ((k, l) in edge_set || (l, k) in edge_set) && continue
        for w in 1:nprocs
            @constraint(model,
                t[k] + sum(task_times[k, w2] * s[k, w2] for w2 in 1:nprocs) <=
                    t[l] + big_m * (2 - s[k, w] - s[l, w]))
        end
    end

    # sum(t) and sum(p) tie-break equally-optimal makespans toward earlier
    # starts and lower cross-proc traffic (matches DagScheduler.jl).
    if !isempty(edge_list)
        @objective(model, Min, sched.Z * t_last_end + sum(t) + sum(p))
    else
        @objective(model, Min, sched.Z * t_last_end + sum(t))
    end

    optimize!(model)

    status = termination_status(model)
    _record_milp_solve_info!(status, has_values(model) ? Float64(objective_value(model)) : NaN)
    if !(status == MOI.OPTIMAL || status == MOI.TIME_LIMIT)
        throw(Sch.SchedulingException("JuMPScheduler: solver returned $status; no feasible schedule found"))
    end
    if status == MOI.TIME_LIMIT && primal_status(model) != MOI.FEASIBLE_POINT
        throw(Sch.SchedulingException("JuMPScheduler: time limit $(sched.time_limit_sec)s hit with no feasible schedule found"))
    end

    s_vals = value.(s)
    @inbounds for k in 1:n_tasks
        proc_idx = findfirst(j -> s_vals[k, j] > 0.5, 1:nprocs)
        if proc_idx === nothing
            throw(Sch.SchedulingException("JuMPScheduler: solver returned no processor assignment for task $k"))
        end
        task = dag_spec.id_to_task[k]
        proc = all_procs[proc_idx]
        schedule[task] = proc
        # Propagate our AOT-computed per-task runtime to Sch's fast path.
        # `task_times[k, proc_idx]` is the same nanosecond estimate the MILP
        # objective minimised for; using it as `options.time_util` means
        # `Sch.has_capacity` skips its `metrics_lookup_runtime` snapshot scan
        # for MILP-scheduled tasks.
        _propagate_aot_time_util!(dag_spec.id_to_spec[k], proc, task_times[k, proc_idx])
    end
    return
end

end # module JuMPExt
