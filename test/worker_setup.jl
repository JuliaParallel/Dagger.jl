# Test workers must have their peer connections before a test issues RPCs from
# another thread. Julia 1.11's stdlib lazy connection condition is thread-affine;
# eager setup avoids that cold wait without changing production defaults.
function add_test_workers(transport::Module, count::Integer;
                          project=Base.active_project(), threads::Integer=1)
    return transport.addprocs(count; lazy=false,
                             exeflags=`--project=$project -t $threads`)
end

# Invoke the first peer RPC on a different thread from the worker's RPC entry
# task. This uses only public transport/thread APIs and does not load Dagger.
function threaded_test_peer(transport::Module, target::Integer)
    @assert Threads.nthreads() >= 2
    entry_tid = Threads.threadid()
    rpc_tid = Ref(0)
    value = Ref(0)
    Threads.@threads :static for i in 1:Threads.nthreads()
        if i == Threads.nthreads()
            rpc_tid[] = Threads.threadid()
            value[] = transport.remotecall_fetch(identity, target, 7)
        end
    end
    return (; entry_tid, rpc_tid=rpc_tid[], value=value[],
            default_tids=collect(Threads.threadpooltids(:default)))
end
