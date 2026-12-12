module ExpiringCaches

using Dates

export Cache, @cacheable

struct TimestampedValue{T}
    value::T
    timestamp::DateTime
end

TimestampedValue(x::T) where {T} = TimestampedValue{T}(x, Dates.now(Dates.UTC))
TimestampedValue{T}(x) where {T} = TimestampedValue{T}(x, Dates.now(Dates.UTC))
timestamp(x::TimestampedValue) = x.timestamp
# Dates.toms also converts Month, Quarter, and Year, which can't be compared with Millisecond;
# the ExpireOnTimeout timer uses the same conversion
expired(x::TimestampedValue, timeout) = Dates.value(Dates.now(Dates.UTC) - x.timestamp) > Dates.toms(timeout)

"""
Abstract type for cache eviction policy
"""
abstract type AbstractStrategy end

"""
Evaluate expiration of value `x` given the strategy `s`.
"""
function expired end

"""
Set trigger for expiration of the (`key`,`val`) pair given the strategy.
"""
function expire!(val::V, key::K, s::S) where {K, V, S <: AbstractStrategy} end

"""
    ExpiringCaches.ExpireOnAccess(timeout::Dates.Period)

Treat values older than `timeout` as missing. An expired value stays in memory
until its key is accessed (`haskey`, `get`, `get!`) or replaced.
"""
struct ExpireOnAccess{P <: Dates.Period} <: AbstractStrategy
    timeout::P
end
expired(x::TimestampedValue, s::ExpireOnAccess) = expired(x, s.timeout)

"""
    ExpiringCaches.ExpireOnTimeout(timeout::Dates.Period)

Remove each value with a timer `timeout` after it is stored, without requiring
access to the cache. Each key has at most one pending timer. When it fires, it
removes the key's value if that value has expired; if the value was replaced in
the meantime, the timer waits until the new value expires. Replacing a value
therefore starts a new expiration period. Callback execution may be delayed by
other tasks.
"""
struct ExpireOnTimeout{P <: Dates.Period} <: AbstractStrategy
    timeout::P
end
expired(x::TimestampedValue, s::ExpireOnTimeout) = expired(x, s.timeout)

"""
    ExpiringCaches.Cache{K, V}(strategy::AbstractStrategy=ExpireOnAccess(Dates.Minute(1)))
    ExpiringCaches.Cache{K, V}(timeout::Dates.Period; purge_on_timeout::Bool=false)

Create a thread-safe, expiring cache whose values expire according to
`strategy`. The `timeout` form uses `ExpireOnAccess(timeout)`, or
`ExpireOnTimeout(timeout)` when `purge_on_timeout=true`.

An `ExpiringCaches.Cache` is an `AbstractDict` and tries to emulate a regular
`Dict` in all respects. It is most useful when the cost of retrieving or
calculating a value is expensive and is able to be "cached" for a certain
amount of time. To avoid using the cache (i.e. to invalidate the cache),
a `Cache` supports the `delete!` and `empty!` methods to remove values
manually.
"""
struct Cache{K, V, S <: AbstractStrategy} <: AbstractDict{K, V}
    lock::ReentrantLock
    cache::Dict{K, TimestampedValue{V}}
    strategy::S
    # counts delete! and empty! calls so get!(f, ...) can tell when one ran during f()
    # ponytail: one count for all keys; a delete! of any key skips caching every in-flight result
    invalidations::Base.RefValue{Int}
    # ExpireOnTimeout: keys with a pending timer. delete! and empty! leave keys here
    # until their timer fires, so no key ever has two timers.
    timed::Set{K}
end
Cache{K, V}(strategy::S = ExpireOnAccess(Dates.Minute(1))) where {K, V, S <: AbstractStrategy} = Cache(ReentrantLock(), Dict{K, TimestampedValue{V}}(), strategy, Ref(0), Set{K}())
Cache{K, V}(timeout::Dates.Period; purge_on_timeout::Bool=false) where {K, V} =
    Cache{K,V}(purge_on_timeout ? ExpireOnTimeout(timeout) : ExpireOnAccess(timeout))

expire!(val, key, cache::Cache) = expire!(val, key, cache.strategy)

function Base.iterate(x::Cache, st...)
    return lock(x.lock) do
        state = iterate(x.cache, st...)
        while state !== nothing && expired(state[1][2], x.strategy)
            state = iterate(x.cache, state[2])
        end
        state === nothing && return nothing
        (k, v), next = state
        return k => v.value, next
    end
end

function Base.haskey(cache::Cache, k)
    lock(cache.lock) do
        if haskey(cache.cache, k)
            x = cache.cache[k]
            if !expired(x, cache.strategy)
                return true
            else
                delete!(cache.cache, k)
                return false
            end
        end
        return false
    end
end

function Base.setindex!(cache::Cache{K, V}, val::V, key::K) where {K, V}
    lock(cache.lock) do
        val_ts = TimestampedValue{V}(val)
        cache.cache[key] = val_ts
        expire!(val_ts, key, cache)
        return val
    end
end

# `default` is untyped, like Dict's: AbstractDict's `getindex` calls `get` with a
# private sentinel default
function Base.get(cache::Cache, key, default)
    lock(cache.lock) do
        if haskey(cache.cache, key)
            x = cache.cache[key]
            if expired(x, cache.strategy)
                delete!(cache.cache, key)
                return default
            else
                return x.value
            end
        else
            return default
        end
    end
end

function Base.get!(cache::Cache{K, V}, key::K, default::V) where {K, V}
    lock(cache.lock) do
        if haskey(cache.cache, key)
            x = cache.cache[key]
            if expired(x, cache.strategy)
                return setindex!(cache, default, key)
            else
                return x.value
            end
        else
            return setindex!(cache, default, key)
        end
    end
end

"""
    get!(f::Function, cache::ExpiringCaches.Cache, key)

Return the unexpired value for `key`, or compute and cache `f()` outside the
cache lock. Other keys remain accessible while `f()` runs. Concurrent callers
may compute the same key more than once; if another caller stores an unexpired
value before `f()` finishes, return that value instead of overwriting it. If
`delete!` or `empty!` runs on the cache while `f()` runs, return `f()`'s result
without caching it, since it may reflect data from before that invalidation.
"""
function Base.get!(f::Function, cache::Cache{K, V}, key::K) where {K, V}
    val, invalidations = lock(cache.lock) do
        if haskey(cache.cache, key)
            x = cache.cache[key]
            if !expired(x, cache.strategy)
                return x, cache.invalidations[]
            end
        end
        return nothing, cache.invalidations[]
    end
    val !== nothing && return val.value
    computed = f()::V
    return lock(cache.lock) do
        if haskey(cache.cache, key)
            x = cache.cache[key]
            if !expired(x, cache.strategy)
                return x.value
            end
        end
        cache.invalidations[] == invalidations || return computed
        setindex!(cache, computed, key)
    end
end

function Base.delete!(cache::Cache{K}, key::K) where {K}
    lock(cache.lock) do
        delete!(cache.cache, key)
        cache.invalidations[] += 1
    end
    return cache
end
function Base.empty!(cache::Cache)
    lock(cache.lock) do
        empty!(cache.cache)
        cache.invalidations[] += 1
    end
    return cache
end
Base.length(cache::Cache) = lock(() -> count(x -> !expired(x, cache.strategy), values(cache.cache)), cache.lock)
# entries can expire between `length` and iteration, so collecting must not preallocate
Base.IteratorSize(::Type{<:Union{Cache, Base.KeySet{<:Any, <:Cache}, Base.ValueIterator{<:Cache}}}) = Base.SizeUnknown()

"""
    @cacheable strategy function_definition::ReturnType

Cache the results of a named function using eviction `strategy`. Both full and
short-form definitions support named positional arguments, with or without type
annotations and default values. Cache keys contain the actual argument values,
so an omitted default and the same explicit value share an entry.

The function must declare `ReturnType`, which is also the cache's value type.
Keyword arguments, variadic arguments, and `where` parameters are not supported.
"""
macro cacheable(strategy, func)
    func isa Expr && func.head in (:function, :(=)) || throw(ArgumentError("@cacheable expects a function definition"))
    func.args[1] isa Expr && func.args[1].head == :(::) || throw(ArgumentError("@cacheable function must specify return type: $func"))
    returnType = func.args[1].args[2]
    sig = func.args[1].args[1]
    sig isa Expr && sig.head == :call || throw(ArgumentError("@cacheable requires a named function with positional arguments"))
    functionBody = func.args[2]
    funcName = sig.args[1]
    internalFuncName = gensym(:cacheable)
    funcArgs = sig.args[2:end]
    args = map(funcArgs) do arg
        arg = arg isa Expr && arg.head == :kw ? arg.args[1] : arg
        if arg isa Symbol
            return (arg, :Any)
        elseif arg isa Expr && arg.head == :(::) && length(arg.args) == 2 && arg.args[1] isa Symbol
            return (arg.args[1], arg.args[2])
        end
        throw(ArgumentError("@cacheable supports named positional arguments only"))
    end
    argNames = first.(args)
    argTypes = last.(args)
    internalSig = Expr(:(::), Expr(:call, internalFuncName, funcArgs...), returnType)
    internalFunction = Expr(:function, internalSig, functionBody)
    cacheName = gensym()
    # package and Base functions are interpolated so they resolve the same in any caller module
    return esc(quote
        const $cacheName = $Cache{Tuple{$(argTypes...)}, $returnType}($strategy)
        $internalFunction
        Base.@__doc__ function $funcName($(funcArgs...))::$returnType
            return $get!($cacheName, $tuple($(argNames...))) do
                $internalFuncName($(argNames...))
            end
        end
        $ExpiringCaches.getcache(f::typeof($funcName)) = $cacheName
        $funcName
    end)
end

function getcache end

# A timer per stored value would keep every replaced value, and its timer task,
# alive until that value's own timeout.
function expire!(val::TimestampedValue{V}, key::K,
                 cache::Cache{K,V,<:ExpireOnTimeout}) where {K, V}
    key in cache.timed && return
    push!(cache.timed, key)
    evict_after(cache, key, Dates.toms(cache.strategy.timeout))
    return
end

# Use one clock reading for the decision and the delay. A second reading
# could fall past the deadline and give Timer a negative delay.
function eviction_delay(x::TimestampedValue, timeout, now)
    age = Dates.value(now - x.timestamp)
    ms = Dates.toms(timeout)
    age > ms && return nothing
    # Values remain valid at exactly the timeout. Wait for the next millisecond.
    return ms - age + 1
end

function evict_after(cache::Cache, key, ms)
    Timer(ms / 1000) do _
        lock(cache.lock) do
            x = get(cache.cache, key, nothing)
            if x !== nothing
                delay = eviction_delay(x, cache.strategy.timeout, Dates.now(Dates.UTC))
                delay === nothing || return evict_after(cache, key, delay)
            end
            delete!(cache.cache, key)
            delete!(cache.timed, key)
        end
    end
    return
end

using PrecompileTools

@compile_workload begin
    cache = ExpiringCaches.Cache{Int, Int}(ExpireOnAccess(Dates.Second(5)))
    @assert length(cache) == 0
    @assert isempty(cache)

    @assert get(cache, 1, 2) == 2
    @assert isempty(cache)

    @assert get!(cache, 1, 2) == 2
    @assert !isempty(cache)

    for (k, v) in cache
        @assert v == 2
    end
end

end # module
