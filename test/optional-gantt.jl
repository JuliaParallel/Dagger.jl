@testset "Optional Gantt entry points" begin
    @test isdefined(Dagger, :draw_gantt)
    @test isdefined(Dagger, :show_gantt)
    @test isdefined(Dagger, :serve_gantt)
    @test Dagger._prof_to_svg("unused.svg", UInt[], Dict(), 1; width=800) === nothing
end
