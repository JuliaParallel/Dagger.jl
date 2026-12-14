module SpanCopyAddressTests

using Dagger, Test
import Dagger: GPUArraysCore, KernelAbstractions

# A backend may expose an opaque buffer handle through `pointer`, while its
# address hook supplies the numeric domain used by aliasing and memory spans.
# Metal <1.10 is one such backend. No Metal device is needed for this contract.
struct OpaquePointer{T}
    address::Ptr{T}
end
struct AddressVector{T} <: GPUArraysCore.AbstractGPUVector{T}
    data::Vector{T}
end
Base.size(x::AddressVector) = size(x.data)
Base.IndexStyle(::Type{<:AddressVector}) = IndexLinear()
Base.getindex(x::AddressVector, i::Int) = x.data[i]
Base.setindex!(x::AddressVector, value, i::Int) = (x.data[i] = value)
Base.pointer(x::AddressVector) = OpaquePointer(pointer(x.data))
Base.reshape(x::AddressVector, ::Colon) = x
Base.collect(x::AddressVector) = copy(x.data)
KernelAbstractions.get_backend(::AddressVector) = KernelAbstractions.CPU()
Dagger.data_address(x::AddressVector) = UInt64(pointer(x.data))

@testset "Span copy backend addresses" begin
    x = AddressVector(Float32.(1:16))
    @test_throws MethodError UInt(pointer(x))
    @test @inferred(Dagger.data_address(x)) == UInt64(pointer(x.data))

    for wrap in (identity, AddressVector)
        @testset "$wrap" begin
            src = wrap(Float32.(1:16))
            dst = wrap(zeros(Float32, 16))
            src_base, dst_base = Dagger.data_address(src), Dagger.data_address(dst)
            src_ptrs = UInt64[src_base + 2*sizeof(Float32), src_base + 8*sizeof(Float32)]
            dst_ptrs = UInt64[dst_base + sizeof(Float32), dst_base + 11*sizeof(Float32)]
            lens = UInt64[3*sizeof(Float32), 2*sizeof(Float32)]
            src_spans = Dagger.LocalMemorySpan.(src_ptrs, lens)
            dst_spans = Dagger.LocalMemorySpan.(dst_ptrs, lens)
            expected = zeros(Float32, 16)
            expected[2:4] = Float32[3, 4, 5]
            expected[12:13] = Float32[9, 10]

            @testset "Descriptor offsets" begin
                dv, sv, doffs, soffs, prefix = @inferred Dagger._build_span_descriptors(
                    dst, src, dst_ptrs, src_ptrs, lens)
                @test dv === dst
                @test sv === src
                @test doffs == UInt32[1, 11]
                @test soffs == UInt32[2, 8]
                @test prefix == UInt32[0, 3, 5]
            end
            @testset "Span copy" begin
                Dagger.multi_span_copy!(dst, src, dst_ptrs, src_ptrs, lens)
                @test collect(dst) == expected
            end
            @testset "Gather" begin
                packed = wrap(zeros(Float32, 5))
                Dagger._multi_span_gather_packed!(packed, src, src_spans)
                @test collect(packed) == Float32[3, 4, 5, 9, 10]
            end
            @testset "Scatter" begin
                packed = wrap(Float32[3, 4, 5, 9, 10])
                scattered = wrap(zeros(Float32, 16))
                base = Dagger.data_address(scattered)
                spans = Dagger.LocalMemorySpan.(UInt64[base + sizeof(Float32),
                    base + 11*sizeof(Float32)], lens)
                Dagger._multi_span_scatter_packed!(scattered, packed, spans)
                @test collect(scattered) == expected
            end
            @testset "Public byte packing" begin
                bytes = zeros(UInt8, 5*sizeof(Float32))
                Dagger.multi_span_gather!(bytes, src, src_spans)
                @test collect(reinterpret(Float32, bytes)) == Float32[3, 4, 5, 9, 10]
                scattered = wrap(zeros(Float32, 16))
                base = Dagger.data_address(scattered)
                spans = Dagger.LocalMemorySpan.(UInt64[base + sizeof(Float32),
                    base + 11*sizeof(Float32)], lens)
                Dagger.multi_span_scatter!(scattered, bytes, spans)
                @test collect(scattered) == expected
            end
        end
    end
end

end # module
