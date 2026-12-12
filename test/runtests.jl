using Test, Dates, ExpiringCaches
using ExpiringCaches: @cacheable, ExpireOnAccess, ExpireOnTimeout

"""
    foo(arg1::Int, arg2::String)

Some docs to check that it doesn't break.
"""
@cacheable ExpireOnAccess(Dates.Second(3)) function foo(arg1::Int, arg2::String)::Float64
    sleep(2)
    return arg1 / length(arg2)
end

@cacheable Dates.Second(3) function foo2(arg1::Int, arg2::String)::Float64
    return arg1 / length(arg2)
end

const untyped_calls = Ref(0)
@cacheable Dates.Minute(1) function cached_untyped(one, two::Int)::Nothing
    untyped_calls[] += 1
    nothing
end

const default_calls = Ref(0)
@cacheable Dates.Minute(1) function cached_defaults(one::Int, two::Int=2, three=one+two)::Int
    default_calls[] += 1
    one + two + three
end

const short_calls = Ref(0)
@cacheable Dates.Minute(1) cached_short(one::Int)::Int = (short_calls[] += 1; one + 1)

const conversion_calls = Ref(0)
@cacheable Dates.Minute(1) function cached_conversion(one::Int)::Float64
    conversion_calls[] += 1
    one
end

module QualifiedCacheable
    const calls = Ref(0)
    function cached end
end
@cacheable Dates.Minute(1) function QualifiedCacheable.cached(one::Int)::Int
    QualifiedCacheable.calls[] += 1
    one + 1
end

module SelectiveImport
    using ExpiringCaches: @cacheable
    using Dates: Minute
    get!(x) = x
    @cacheable Minute(1) plusone(x::Int)::Int = x + 1
end

# @noinline so no caller frame keeps the value alive
@noinline function store_new!(cache, i)
    value = [i]
    cache[1] = value
    return WeakRef(value)
end

struct RecordingStrategy <: ExpiringCaches.AbstractStrategy
    keys::Vector{Int}
end
ExpiringCaches.expired(::ExpiringCaches.TimestampedValue, ::RecordingStrategy) = false
ExpiringCaches.expire!(val, key, strategy::RecordingStrategy) = push!(strategy.keys, key)

@testset "ExpiringCaches" begin

cache = ExpiringCaches.Cache{Int, Int}(ExpireOnAccess(Dates.Second(5)))
@test length(cache) == 0
@test isempty(cache)

@test get(cache, 1, 2) == 2
@test isempty(cache)

@test get!(cache, 1, 2) == 2
@test !isempty(cache)

for (k, v) in cache
    @test v == 2
end

sleep(5)

# test that key isn't used after it expires
@test get(cache, 1, 3) == 3

@test get!(()->4, cache, 1) == 4

# like Dict, delete! and empty! return the cache, not its internal Dict
@test delete!(cache, 1) === cache
@test isempty(cache)
cache[1] = 5
@test !isempty(cache)
@test empty!(cache) === cache
@test isempty(cache)

@testset "cacheable function signatures" begin
    @test cached_untyped(1, 2) === nothing
    @test cached_untyped(1, 2) === nothing
    @test untyped_calls[] == 1
    @test cached_untyped("one", 2) === nothing
    @test cached_untyped("one", 2) === nothing
    @test untyped_calls[] == 2

    @test cached_defaults(1) == 6
    @test cached_defaults(1, 2) == 6
    @test cached_defaults(1, 2, 3) == 6
    @test default_calls[] == 1
    @test cached_defaults(1, 4) == 10
    @test cached_defaults(1, 4, 5) == 10
    @test default_calls[] == 2
    @test cached_defaults(1, 4, 3) == 8
    @test default_calls[] == 3

    @test cached_short(1) == 2
    @test cached_short(1) == 2
    @test short_calls[] == 1

    @test cached_conversion(1) === 1.0
    @test cached_conversion(1) === 1.0
    @test conversion_calls[] == 1

    @test QualifiedCacheable.cached(1) == 2
    @test QualifiedCacheable.cached(1) == 2
    @test QualifiedCacheable.calls[] == 1

    # the module imports only the macro and has its own get!
    @test SelectiveImport.plusone(1) == 2
end

@testset "timeout evicts stored values" begin
    cache = Cache{Int, Int}(ExpireOnTimeout(Dates.Millisecond(800)))
    # length skips expired entries even if the timer failed to remove them.
    purged() = lock(cache.lock) do
        isempty(cache.cache) && isempty(cache.timed)
    end
    cache[1] = 2
    sleep(0.05)
    @test length(cache) == 1
    @test timedwait(purged, 5.0) == :ok
    cache[1] = 3
    @test timedwait(purged, 5.0) == :ok
    @test isempty(cache)
end

@testset "timer delay at the expiration boundary" begin
    start = Dates.DateTime(2026, 1, 1)
    timeout = Dates.Millisecond(30)
    deadline = start + timeout
    original = ExpiringCaches.TimestampedValue(1, start)
    replacement = ExpiringCaches.TimestampedValue(2, start + Dates.Millisecond(10))
    @test ExpiringCaches.eviction_delay(original, timeout, deadline) == 1
    @test ExpiringCaches.eviction_delay(original, timeout, deadline + Dates.Millisecond(5)) === nothing
    @test ExpiringCaches.eviction_delay(replacement, timeout, deadline) == 11
    @test ExpiringCaches.eviction_delay(original, timeout, start - Dates.Millisecond(5)) == 36
end

@testset "timeout keeps only the current value alive" begin
    cache = Cache{Int, Vector{Int}}(ExpireOnTimeout(Dates.Second(3)))
    replaced = [store_new!(cache, i) for i in 1:3]
    sleep(1.5)
    current = store_new!(cache, 4)
    GC.gc(true)
    @test all(ref -> ref.value === nothing, replaced)
    # the first value's timeout has passed; the current value has 1s left
    sleep(2)
    @test haskey(cache, 1)
    @test timedwait(() -> (GC.gc(true); current.value === nothing), 5.0) == :ok
    deleted = store_new!(cache, 5)
    delete!(cache, 1)
    GC.gc(true)
    @test deleted.value === nothing
end

@testset "purge_on_timeout keyword" begin
    @test Cache{Int, Int}(Dates.Second(1)).strategy === ExpireOnAccess(Dates.Second(1))
    @test Cache{Int, Int}(Dates.Second(1); purge_on_timeout=true).strategy === ExpireOnTimeout(Dates.Second(1))
end

@testset "calendar period timeouts" begin
    for strategy in (ExpireOnAccess, ExpireOnTimeout), timeout in (Dates.Month(1), Dates.Year(1))
        cache = Cache{Int, Int}(strategy(timeout))
        cache[1] = 2
        @test cache[1] == 2
        @test length(cache) == 1
    end
    # a month is 30.436875 days, as Dates.toms counts it
    month = ExpireOnAccess(Dates.Month(1))
    stored(age) = ExpiringCaches.TimestampedValue{Int}(1, Dates.now(Dates.UTC) - age)
    @test !ExpiringCaches.expired(stored(Dates.Day(30)), month)
    @test ExpiringCaches.expired(stored(Dates.Day(31)), month)
end

@testset "custom strategy expiration hook" begin
    strategy = RecordingStrategy(Int[])
    cache = Cache{Int, Int}(strategy)
    cache[1] = 2
    @test strategy.keys == [1]
    @test get(cache, 1, 0) == 2
end

@testset "expired entries are neither counted nor collected" begin
    cache = Cache{String, Int}(Dates.Millisecond(1))
    cache["a"] = 1
    cache["b"] = 2
    sleep(0.05)
    @test length(cache) == 0
    @test isempty(collect(cache))
    @test isempty(collect(keys(cache)))
    @test isempty(collect(values(cache)))
    live = Cache{String, Int}(Dates.Minute(1))
    live["c"] = 3
    @test length(live) == 1
    @test collect(live) == ["c" => 3]
    @test collect(keys(live)) == ["c"]
    @test first(live) === ("c" => 3)
end

@testset "indexing and lookups like a Dict" begin
    cache = Cache{Int, Int}(Dates.Minute(1))
    cache[1] = 2
    @test cache[1] == 2
    @test_throws KeyError cache[3]
    @test get(cache, 1, nothing) == 2
    @test get(cache, 3, nothing) === nothing
    @test haskey(cache, 1.0)
    @test get(cache, 1.0, 0) == 2
    stale = Cache{Int, Int}(Dates.Millisecond(1))
    stale[1] = 2
    sleep(0.05)
    @test_throws KeyError stale[1]
    @test isempty(stale.cache)
end

@testset "get! cached nothing" begin
    for V in (Nothing, Union{Nothing, Int})
        cache = Cache{Int, V}(Dates.Minute(1))
        cache[1] = nothing
        calls = Ref(0)
        @test get!(() -> (calls[] += 1; nothing), cache, 1) === nothing
        @test calls[] == 0
    end
end

@testset "get! permits access to another key" begin
    cache = Cache{Int, Int}(Dates.Minute(1))
    started = Channel{Nothing}(1)
    release = Channel{Nothing}(1)
    first = @async get!(cache, 1) do
        put!(started, nothing)
        take!(release)
        1
    end
    take!(started)
    second = @async get!(() -> 2, cache, 2)
    status = timedwait(() -> istaskdone(second), 5.0)
    put!(release, nothing)
    @test status == :ok
    @test fetch(first) == 1
    @test fetch(second) == 2
end

@testset "get! preserves a newer value" begin
    for newer in (nothing, 99)
        cache = Cache{Int, Union{Nothing, Int}}(Dates.Minute(1))
        started = Channel{Nothing}(1)
        release = Channel{Nothing}(1)
        pending = @async get!(cache, 1) do
            put!(started, nothing)
            take!(release)
            5
        end
        take!(started)
        writer = @async setindex!(cache, newer, 1)
        status = timedwait(() -> istaskdone(writer), 5.0)
        put!(release, nothing)
        @test status == :ok
        fetch(writer)
        @test fetch(pending) === newer
        @test get(cache, 1, nothing) === newer
    end
end

@testset "get! does not cache a value computed before delete! or empty!" begin
    for invalidate! in (cache -> delete!(cache, 1), empty!)
        cache = Cache{Int, String}(Dates.Minute(1))
        source = Ref("old")
        started = Channel{Nothing}(1)
        release = Channel{Nothing}(1)
        pending = @async get!(cache, 1) do
            value = source[]
            put!(started, nothing)
            take!(release)
            value
        end
        take!(started)
        source[] = "new"
        invalidate!(cache)
        put!(release, nothing)
        @test fetch(pending) == "old"
        @test get!(() -> source[], cache, 1) == "new"
    end
end

@test foo(1, "ffff") == 0.25
tm = @elapsed foo(1, "ffff")
@test tm < 2 # test that normal function body wasn't executed
sleep(3)
tm = @elapsed foo(1, "ffff")
@test tm > 2 # test that normal function body was executed

cache = ExpiringCaches.Cache{Int, Int}(ExpireOnTimeout(Dates.Second(5)))
cache[1] = 2
@test !isempty(cache)
sleep(3)
cache[1] = 3
sleep(2.5)
# key isn't purged because we replaced it, so timer is "reset"
@test !isempty(cache)
sleep(3)
# key is now purged w/o being accessed
@test length(cache) == 0
@test isempty(cache)

end
