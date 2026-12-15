using Literate

const EXAMPLE_DIR = joinpath(@__DIR__, "src", "examples")

function link_example(content)
    edit_url = match(r"EditURL = \"(.+?)\"", content)
    edit_url === nothing && return content
    link = "[View this file on GitHub]($(edit_url[1])).\n\n"
    footer = match(r"^(---\n\n\*This page was generated using)"m, content)
    return footer === nothing ? content * "\n\n" * link :
           replace(content, footer[1] => link * footer[1]; count=1)
end

function literate_examples(example_dir=EXAMPLE_DIR)
    for file in sort(readdir(example_dir))
        endswith(file, ".jl") || continue
        Literate.markdown(joinpath(example_dir, file), example_dir;
                         documenter=true, postprocess=link_example, execute=false)
    end
    return
end

example_pages(example_dir=EXAMPLE_DIR) =
    [joinpath("examples", file) for file in sort(readdir(example_dir)) if endswith(file, ".md")]
