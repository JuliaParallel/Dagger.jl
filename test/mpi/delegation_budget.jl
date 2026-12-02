@testset "Delegation argument budgets include keyword and bits values" begin
    payload = zeros(UInt8, 4096)
    rec = MPIExt.LendRecord(UInt64(1), identity, (1,), (; payload))
    @test MPIExt.lend_args_bytes(rec) == sizeof(1) + sizeof(payload)
    pairs_rec = MPIExt.LendRecord(UInt64(2), identity, (), pairs((; payload)))
    @test MPIExt.lend_args_bytes(pairs_rec) == sizeof(payload)
    bits = ntuple(_ -> UInt64(1), 256)
    rec = MPIExt.LendRecord(UInt64(3), identity, (bits,), (;))
    @test MPIExt.lend_args_bytes(rec) == sizeof(bits)
    @test MPIExt.lend_args_bytes(MPIExt.LendRecord(UInt64(4), identity, (), (;))) == 0
end
