# Shared test bodies for Datadeps field dependencies (`Deps(x, InOut(:field))`).
#
# An isbits field of a mutable struct is memory inside the struct, so its
# dependency must describe that memory. It used to come out as `NoAliasing`
# (the aliasing of the isbits *value*), so a write from another memory space
# was never copied back, and nothing ordered it against other uses of the field.
#
# Run from test/datadeps.jl (threads / Distributed) and test/mpi/cpu.jl (MPI).
# `writeback_visible` must be false on MPI ranks that do not own the origin,
# whose replica of a bare Julia object is never written back to.

@everywhere begin
    mutable struct FieldBox
        value::Int
        other::Float64
        v::Vector{Float64}
    end
    field_set_value!(X::FieldBox, x::Int) = (X.value = x; nothing)
    field_set_other!(X::FieldBox, x::Float64) = (X.other = x; nothing)
    field_get_value(X::FieldBox) = X.value
    field_set_ref!(R::Base.RefValue{Int}, x::Int) = (R[] = x; nothing)
    mutable struct ScalarFieldBox
        value::Int
        other::Float64
    end
    field_set_value!(X::ScalarFieldBox, x::Int) = (X.value = x; nothing)
    field_get_value(X::ScalarFieldBox) = X.value
    function Dagger.move!(::typeof(identity), to_space::Dagger.MemorySpace,
                          from_space::Dagger.MemorySpace, to::ScalarFieldBox, from::ScalarFieldBox)
        to.value = from.value
        to.other = from.other
        return
    end
    mutable struct FlexibleFieldBox{T}
        value::T
        other::Int
    end
    field_set_value!(X::FlexibleFieldBox, x) = (X.value = x; nothing)
    field_get_value(X::FlexibleFieldBox) = X.value
    field_get_nested_value(X::Union{Tuple,NamedTuple}) = first(X).value
    field_set_nested_value!(X::Union{Tuple,NamedTuple}, value) = (first(X).value = value; nothing)
    field_set_ref!(R::Base.RefValue{Any}, x) = (R[] = x; nothing)
    function Dagger.move!(::typeof(identity), to_space::Dagger.MemorySpace,
                          from_space::Dagger.MemorySpace, to::FlexibleFieldBox{T}, from::FlexibleFieldBox{T}) where T
        to.value = from.value
        to.other = from.other
        return
    end
end

function test_reference_field_writes(; scope, reader_scope=scope, writeback_visible=true, hierarchical=nothing)
    cases = ((Any, 0, 42), (Real, 0, 42), (Union{Nothing,Int}, nothing, 42),
             (String, "before", "after"), (Symbol, :before, :after))
    for (T, initial, replacement) in cases, whole_writer in (false, true)
        X = FlexibleFieldBox{T}(initial, 17)
        seen = nothing
        Dagger.spawn_datadeps(; hierarchical) do
            if whole_writer
                Dagger.@spawn scope=scope field_set_value!(InOut(X), replacement)
                seen = Dagger.@spawn scope=reader_scope field_get_value(Deps(X, In(:value)))
            else
                Dagger.@spawn scope=scope field_set_value!(Deps(X, InOut(:value)), replacement)
                seen = Dagger.@spawn scope=reader_scope field_get_value(In(X))
            end
        end
        @test fetch(seen) == replacement
        if writeback_visible
            @test X.value == replacement
            @test X.other == 17
        end
    end
    R = Ref{Any}(0)
    Dagger.spawn_datadeps(; hierarchical) do
        Dagger.@spawn scope=scope field_set_ref!(Deps(R, InOut(:x)), 42)
    end
    writeback_visible && @test R[] == 42
end

function test_isbits_field_writes(; scope, reader_scope=scope, writeback_visible=true, hierarchical=nothing)
    X = FieldBox(0, 0.0, zeros(4))
    R = Ref(0)
    seen = nothing
    Dagger.spawn_datadeps(; hierarchical) do
        Dagger.@spawn scope=scope field_set_value!(Deps(X, InOut(:value)), 42)
        # A different field of the same object: copied back on its own.
        Dagger.@spawn scope=scope field_set_other!(Deps(X, Out(:other)), 1.5)
        Dagger.@spawn scope=scope field_set_ref!(Deps(R, InOut(:x)), 42)
        # Ordered after the write to the same field.
        seen = Dagger.@spawn scope=reader_scope field_get_value(Deps(X, In(:value)))
    end
    @test fetch(seen) == 42
    if writeback_visible
        @test X.value == 42
        @test X.other == 1.5
        @test R[] == 42
    end

    # A field overlaps the parent, in either access order. Callers place the
    # writer and reader independently to exercise copies between spaces.
    for whole_writer in (false, true)
        X = ScalarFieldBox(0, 0.0)
        Dagger.spawn_datadeps(; hierarchical) do
            if whole_writer
                Dagger.@spawn scope=scope field_set_value!(InOut(X), 42)
                seen = Dagger.@spawn scope=reader_scope field_get_value(Deps(X, In(:value)))
            else
                Dagger.@spawn scope=scope field_set_value!(Deps(X, InOut(:value)), 42)
                seen = Dagger.@spawn scope=reader_scope field_get_value(In(X))
            end
        end
        @test fetch(seen) == 42
        writeback_visible && @test X.value == 42
    end
end

function test_nested_field_remainders()
    # An immutable wrapper's spans can reach a mutable child's reference slot.
    X = FlexibleFieldBox{Any}("before", 17)
    wrapped = (X,)
    @test Dagger.remainder_needs_fields(typeof(wrapped))
    spans = Dagger.memory_spans(Dagger.field_aliasing(X, :value))
    payload = Dagger.gather_field_remainder(wrapped, spans)
    @test all(iszero, payload.bytes)
    @test only(payload.values).second == "before"
    # Round-trip the actual payload, rather than copying process-local pointer
    # bytes. Scatter into a separate object while preserving its other field.
    buffer = IOBuffer()
    Dagger.serialize(buffer, payload)
    seekstart(buffer)
    received = Dagger.deserialize(buffer)
    Y = FlexibleFieldBox{Any}("destination", 23)
    dest_spans = Dagger.memory_spans(Dagger.field_aliasing(Y, :value))
    Dagger.scatter_field_remainder!((Y,), received, dest_spans)
    @test Y.value == "before"
    @test Y.other == 23
end

function test_nested_field_writes(; scope, reader_scope=scope, writeback_visible=true, hierarchical=nothing)
    for named in (false, true), whole_writer in (false, true)
        X = FlexibleFieldBox{Any}("before", 17)
        wrapped = named ? (; box=X) : (X,)
        seen = nothing
        Dagger.spawn_datadeps(; hierarchical) do
            if whole_writer
                Dagger.@spawn scope=scope field_set_nested_value!(InOut(wrapped), "nested")
                seen = Dagger.@spawn scope=reader_scope field_get_value(Deps(X, In(:value)))
            else
                Dagger.@spawn scope=scope field_set_value!(Deps(X, InOut(:value)), "nested")
                seen = Dagger.@spawn scope=reader_scope field_get_nested_value(In(wrapped))
            end
        end
        @test fetch(seen) == "nested"
        writeback_visible && @test X.value == "nested"
    end
end
