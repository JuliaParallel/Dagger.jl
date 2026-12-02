using Dagger
const A=zeros(64)
function region()
 Dagger.spawn_datadeps(;hierarchical=false) do
  Dagger.@spawn (x->(x .+= 1; nothing))(Dagger.InOut(A))
 end
end
function measure()
 for i=1:10; region(); end
 GC.gc()
 best=(typemax(Int),typemax(Int))
 for i=1:5
  before=Base.gc_num(); region(); d=Base.GC_Diff(Base.gc_num(),before)
  best=min(best,(Base.gc_alloc_count(d),Int(d.allocd)))
 end
 println("REGION_ALLOCS=",best)
end
measure()
