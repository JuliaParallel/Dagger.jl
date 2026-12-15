# #

# ## Setting up the cluster

using Distributed
addprocs(2; exeflags=`--project=$(dirname(Base.active_project())) --threads=2`)

# ## Loading Dagger

@everywhere using Dagger

# ## Hierarchical parallelism
# 
# Each Julia worker is modeled as a `OSProc` which can have multiple `ThreadProc`
# assigned to it. Let's walk all workers and discover how many `ThreadProc`s there are.

p = sum(length(Dagger.get_processors(Dagger.OSProc(id))) for id in workers())

# ## NNMF

function nnmf(X, W, H)
    # H update
    H = (H .* (W' * (X ./ (W * H))) ./ (sum(W; dims=1))')
    # W update
    W = (W .* ((X ./ (W * H)) * (H')) ./ (sum(H; dims=2)'))
    # error estimate
    (X - W * H, W, H)
end

# ## Sample data

ncol = 96
nrow = 128
nfeatures = 12

# Allocate bounded example data and wait for every fixture.

X = rand(Blocks(32, ncol÷p), nrow, ncol)
W = rand(Blocks(32, nfeatures), nrow, nfeatures)
H = rand(Blocks(nfeatures, ncol÷p), nfeatures, ncol)
wait(X)
wait(W)
wait(H)

# ## Run a NMF step

err, W, H = nnmf(X, W, H)
collect(err)
