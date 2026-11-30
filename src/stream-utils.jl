"""
    throughput_monitor(ctr, x)

Forward the values produced by `x` and print their byte rate at most once per
0.1 seconds as values arrive. `ctr` is a shared mutable byte counter initialized
to zero. Count each value after task arguments have been materialized, so
varying payload sizes are measured rather than the producer task handle.
Use `Threads.Atomic` for a counter with concurrent writers; other counter
implementations must have only one writer.
"""
function throughput_monitor(ctr, x)
    time_start = time_ns()
    last_print = Ref(time_start)
    return Dagger.@spawn _measure_throughput!(ctr, time_start, last_print, x)
end

function _measure_throughput!(ctr, time_start, last_print, x)
    _measure_throughput!(ctr, x)
    now = time_ns()
    if now - last_print[] >= 100_000_000
        throughput = ctr[] / ((now - time_start) / 1e9)
        print("\e[1K\e[100D")
        print("Throughput: $(round(throughput; digits=3)) bytes/second")
        last_print[] = now
    end
    return x
end

_add_throughput_bytes!(ctr, n) = (ctr[] += n)
_add_throughput_bytes!(ctr::Threads.Atomic{T}, n) where T = Threads.atomic_add!(ctr, convert(T, n))

function _measure_throughput!(ctr, x)
    _add_throughput_bytes!(ctr, sizeof(x))
    return x
end
