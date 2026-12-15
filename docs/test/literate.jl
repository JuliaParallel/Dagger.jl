using Test
include("../literate.jl")

@testset "Literate example links" begin
    source = "```@meta\nEditURL = \"https://example.test/example.jl\"\n```\n"
    footer = "---\n\n*This page was generated using Literate.jl.*"
    linked = link_example(source * footer)
    @test occursin("[View this file on GitHub](https://example.test/example.jl)", linked)
    @test endswith(linked, footer)
    @test link_example("plain markdown") == "plain markdown"
    @test occursin("View this file", link_example(source))
    mktempdir() do directory
        write(joinpath(directory, "example.jl"), "# # Example\nerror(\"must not execute\")\n")
        @test isnothing(literate_examples(directory))
        @test isfile(joinpath(directory, "example.md"))
        @test example_pages(directory) == [joinpath("examples", "example.md")]
    end
end
