# Shared by the CI driver and its tests; no package installation or benchmark run.
function is_distributed_benchmark(env)
    tryparse(Int, get(env, "BENCHMARK_MPI_RANKS", "0")) == 0 || return false
    workers = tryparse(Int, first(split(get(env, "BENCHMARK_PROCS", "0:1"), ':'; limit=2)))
    return something(workers, 0) > 0 || !isempty(get(env, "BENCHMARK_REMOTES", ""))
end

function fixed_allocation_peer(name, key)
    parts = split(name, '/'; limit=4)
    length(parts) == 4 || return nothing
    suite, method, size, leaf = parts
    method == "dagger" && startswith(size, "N=") || return nothing
    if suite == "linalg" && leaf == "lu"
        fixed = "lu! (fixed workspace)"
    elseif suite == "array" && leaf == "add (X + X)" && key == "memory"
        # The fixed destination uses broadcast submission. Keep the count
        # gate on ordinary addition, whose placement noise showed up in bytes.
        fixed = "add! (fixed destination)"
    else
        return nothing
    end
    return join((suite, method, size, fixed), '/')
end

is_allocation_value(value) = value isa Real && !(value isa Bool) && isfinite(value) && value >= 0

function sampled_allocation(results, name, key, min_samples)
    stats = get(results, name, nothing)
    stats === nothing && return nothing
    count = get(stats, "samples", 0)
    count isa Integer && !(count isa Bool) && count > 0 && count >= min_samples || return nothing
    value = get(stats, key, nothing)
    return is_allocation_value(value) ? value : nothing
end

function has_sampled_allocation_pair(base, cur, name, key, min_samples)
    peer = fixed_allocation_peer(name, key)
    peer === nothing && return false
    baseline = sampled_allocation(base, peer, key, min_samples)
    baseline !== nothing && baseline > 0 || return false
    return sampled_allocation(cur, peer, key, min_samples) !== nothing
end

function compare_benchmarks(base, cur; threshold=0.10, alloc_threshold=0.25,
                            noise_tolerance=1.0, min_samples=5,
                            pair_distributed_allocations=false)
    regressions = Tuple{String,String,Float64}[]
    improvements = Tuple{String,String,Float64}[]
    within_noise = Tuple{String,String,Float64}[]
    insufficient = Tuple{String,String,Float64}[]
    advisory_allocations = Tuple{String,String,Float64}[]
    metrics = (("time", "median", threshold), ("allocs", "allocs", alloc_threshold),
               ("memory", "memory", alloc_threshold))
    for (name, stats) in cur
        name == "time_to_load" && continue
        haskey(base, name) || continue
        for (label, key, limit) in metrics
            bm = get(base[name], key, nothing)
            cm = get(stats, key, nothing)
            (bm === nothing || cm === nothing || bm == 0) && continue
            key != "median" && !(is_allocation_value(bm) && is_allocation_value(cm)) && continue
            ratio = cm / bm
            regression = ratio > 1 + limit
            improvement = ratio < 1 - limit
            (regression || improvement) || continue
            if key != "median" && pair_distributed_allocations &&
               has_sampled_allocation_pair(base, cur, name, key, min_samples)
                push!(advisory_allocations, (name, label, ratio))
                continue
            end
            if key == "median" &&
               (get(base[name], "samples", 0) < min_samples || get(stats, "samples", 0) < min_samples)
                push!(insufficient, (name, label, ratio))
                continue
            end
            if key == "median" && noise_tolerance > 0
                # Missing spread is not evidence of a repeatable change, even
                # when a caller supplies sufficient sample counts.
                if !all(s -> haskey(s, "25") && haskey(s, "75"), (base[name], stats))
                    push!(insufficient, (name, label, ratio))
                    continue
                end
                base_hw = noise_tolerance * (base[name]["75"] - base[name]["25"])
                cur_hw = noise_tolerance * (stats["75"] - stats["25"])
                significant = regression ? cm - cur_hw > bm + base_hw :
                                           cm + cur_hw < bm - base_hw
                if !significant
                    push!(within_noise, (name, label, ratio))
                    continue
                end
            end
            push!(regression ? regressions : improvements, (name, label, ratio))
        end
    end
    sort!(regressions; by=last, rev=true)
    sort!(improvements; by=last)
    sort!(within_noise; by=last, rev=true)
    sort!(insufficient; by=last, rev=true)
    sort!(advisory_allocations; by=last, rev=true)
    return (; regressions, improvements, within_noise, insufficient, advisory_allocations)
end

# Airspeed's flattened statistics omit the number of measurements. Recover the
# actual count from each raw Trial, not params.samples (which is only a limit).
function attach_sample_counts!(flat, raw, prefix="")
    if haskey(raw, "times")
        haskey(flat, prefix) && (flat[prefix]["samples"] = length(raw["times"]))
    elseif haskey(raw, "data")
        for (key, value) in raw["data"]
            name = isempty(prefix) ? string(key) : prefix * "/" * string(key)
            attach_sample_counts!(flat, value, name)
        end
    end
    return flat
end

# Only timing regressions trigger a second independent comparison. Allocation
# gates still stand alone, but an already available repeat must not explicitly
# contradict a claimed allocation regression or improvement. Missing/neutral
# repeat allocation data leaves the original gate unchanged.
function confirm_timing_regressions(first, second)
    confirmed = Set((name, metric) for (name, metric, _) in second.regressions if metric == "time")
    reversed_regressions = Set((name, metric) for (name, metric, _) in second.regressions
                               if metric in ("allocs", "memory"))
    reversed_improvements = Set((name, metric) for (name, metric, _) in second.improvements
                                if metric in ("allocs", "memory"))
    insufficient = copy(first.insufficient)
    regressions = filter(first.regressions) do entry
        name, metric, _ = entry
        keep = metric == "time" ? (name, metric) in confirmed :
                                  !((name, metric) in reversed_improvements)
        keep || push!(insufficient, entry)
        keep
    end
    improvements = filter(first.improvements) do entry
        name, metric, _ = entry
        keep = !((name, metric) in reversed_regressions)
        keep || push!(insufficient, entry)
        keep
    end
    sort!(insufficient; by=last, rev=true)
    return (; first..., regressions, improvements, insufficient)
end
