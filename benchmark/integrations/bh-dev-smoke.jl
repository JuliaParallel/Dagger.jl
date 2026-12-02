using Dagger, Test
using Dagger: In, Out, InOut
inc_bh!(x) = (x .+= 1; nothing)
add_bh!(x,y) = (x .+= y; nothing)
@testset "Combined planner modes" begin
 for scheduler in (Dagger.RoundRobinScheduler(), Dagger.LayeredScheduler(), Dagger.GreedyScheduler())
  for hierarchical in (false,true), sync in (false,true), launch_wait in (false,true)
   a=zeros(Int,32); b=ones(Int,32)
   for _ in 1:3
    Dagger.spawn_datadeps(;scheduler=similar(scheduler), hierarchical,sync,launch_wait) do
     Dagger.@spawn inc_bh!(InOut(a))
     Dagger.@spawn add_bh!(InOut(a),In(b))
    end
   end
   Dagger.synchronize()
   @test a == fill(6,32)
  end
 end
end
@testset "Flat async and value dependency" begin
 a=zeros(Int,300)
 Dagger.spawn_datadeps(;hierarchical=false) do
  for i in eachindex(a)
   Dagger.@spawn inc_bh!(InOut(view(a,i:i)))
  end
 end
 @test a==ones(Int,300)
 @test Dagger.DATADEPS_FLAT_ASYNC_REGIONS[]>0
 t=Dagger.spawn_datadeps(;hierarchical=false) do
  x=Dagger.@spawn identity(3)
  Dagger.@spawn +(x,4)
 end
 @test fetch(t)==7
end
@testset "Owner computes with carried state" begin
 for launch_wait in (false,true)
  a=zeros(Int,32)
  Dagger.spawn_datadeps(;hierarchical=false,sync=false) do
   Dagger.@spawn inc_bh!(InOut(a))
  end
  old=Dagger.OWNER_COMPUTES_REGIONS[]
  Dagger.owner_computes_regions!(true)
  try
   Dagger.spawn_datadeps(;hierarchical=false,sync=true,launch_wait) do
    Dagger.@spawn inc_bh!(InOut(a))
   end
   @test a==fill(2,32)
  finally
   Dagger.owner_computes_regions!(old)
  end
 end
end
println("COMBINED_MODES_OK")
