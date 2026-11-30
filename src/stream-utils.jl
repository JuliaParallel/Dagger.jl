"""
    throughput_monitor(ctr, x)

Forward the values produced by `x` and periodically print their byte rate.
`ctr` is a shared mutable byte counter, initialized to zero. Count each value
after task arguments have been materialized, so varying payload sizes are
measured rather than the size of the producer task handle.
"""
function throughput_monitor(ctr, x)
    time_start = time_ns()

    Dagger.spawn(ctr, time_start) do ctr, time_start
        # Measure throughput
        elapsed_time_ns = time_ns() - time_start
        elapsed_time_s = elapsed_time_ns / 1e9
        throughput = ctr[] / elapsed_time_s

        # Print measured throughput
        print("\e[1K\e[100D")
        print("Throughput: $(round(throughput; digits=3)) bytes/second")

        # Sleep for a bit
        sleep(0.1)
    end
    return Dagger.@spawn _measure_throughput!(ctr, x)
end

function _measure_throughput!(ctr, x)
    ctr[] += sizeof(x)
    return x
end
