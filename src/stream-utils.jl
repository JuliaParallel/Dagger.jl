mutable struct _ThroughputClock
    start_ns::UInt64
    last_print_ns::UInt64
    _ThroughputClock() = new(0, 0)
end

"""
    throughput_monitor(ctr, x)

Forward the values produced by `x` and print their byte rate at most once per
0.1 seconds as values arrive. `ctr` is a shared mutable byte counter initialized
to zero. Count each value after task arguments have been materialized, so
varying payload sizes are measured rather than the producer task handle.
The rate window starts at the first payload on the forwarding worker.
Use `Threads.Atomic` for a counter with concurrent writers; other counter
implementations must have only one writer.
"""
function throughput_monitor(ctr, x)
    clock = _ThroughputClock()
    return Dagger.@spawn _measure_throughput!(ctr, clock, x)
end

function _measure_throughput!(ctr, clock::_ThroughputClock, x)
    now = time_ns()
    if clock.start_ns == 0
        clock.start_ns = now
        clock.last_print_ns = now
    end
    _measure_throughput!(ctr, x)
    if now - clock.last_print_ns >= 100_000_000
        throughput = ctr[] / ((now - clock.start_ns) / 1e9)
        print("\e[1K\e[100D")
        print("Throughput: $(round(throughput; digits=3)) bytes/second")
        clock.last_print_ns = now
    end
    return x
end

_add_throughput_bytes!(ctr, n) = (ctr[] += n)
_add_throughput_bytes!(ctr::Threads.Atomic{T}, n) where T = Threads.atomic_add!(ctr, convert(T, n))

function _measure_throughput!(ctr, x)
    _add_throughput_bytes!(ctr, sizeof(x))
    return x
end
