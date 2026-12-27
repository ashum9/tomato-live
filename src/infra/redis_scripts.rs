use redis::Script;
use std::sync::OnceLock;

/// Atomic rider location ping + GEOADD (lng first!) + 60s liveness TTL + heartbeat ZSET + hash.
/// KEYS: [1]=riders:geo, [2]=rider:alive:{id}, [3]=riders:heartbeats, [4]=rider:live:{id}
/// ARGV: [1]=rider_id, [2]=lng, [3]=lat, [4]=now_ms, [5]=offline_ttl_secs, [6]=speed_mps, [7]=h3_cell
pub fn rider_ping_script() -> &'static Script {
    static SCRIPT: OnceLock<Script> = OnceLock::new();
    SCRIPT.get_or_init(|| {
        Script::new(
            r#"
            redis.call('GEOADD', KEYS[1], ARGV[2], ARGV[3], ARGV[1])
            redis.call('SET', KEYS[2], ARGV[4], 'EX', tonumber(ARGV[5]))
            redis.call('ZADD', KEYS[3], ARGV[4], ARGV[1])
            redis.call('HSET', KEYS[4],
                'lat', ARGV[3],
                'lng', ARGV[2],
                'speed_mps', ARGV[6],
                'h3_cell', ARGV[7],
                'updated_at_ms', ARGV[4]
            )
            redis.call('EXPIRE', KEYS[4], math.max(180, tonumber(ARGV[5]) * 3))
            return 1
            "#,
        )
    })
}

/// Atomic multi-bucket dry-run-then-commit GCRA rate limiter.
/// Uses redis.call('TIME') so it is immune to app clock skew and boundary burst spikes.
/// Never burns tokens from Bucket 1 if Bucket 2 rejects!
///
/// KEYS: 1 or 2 keys (e.g. actor key, optional ip backstop key)
/// ARGV: for each key i=1..#KEYS: emission_interval_us, burst_capacity; final arg: cost (default 1)
/// Returns: { allowed (0/1), limit, remaining, reset_after_us, retry_after_us }
pub fn gcra_rate_limit_script() -> &'static Script {
    static SCRIPT: OnceLock<Script> = OnceLock::new();
    SCRIPT.get_or_init(|| {
        Script::new(
            r#"
            local t = redis.call('TIME')
            local now_us = tonumber(t[1]) * 1000000 + tonumber(t[2])
            local num_keys = #KEYS
            local cost = tonumber(ARGV[num_keys * 2 + 1]) or 1

            local states = {}
            local worst_retry_us = 0
            local worst_reset_us = 0
            local rejected_idx = 0

            for i = 1, num_keys do
                local emission_us = tonumber(ARGV[(i - 1) * 2 + 1])
                local burst = tonumber(ARGV[(i - 1) * 2 + 2])
                local limit_offset = burst * emission_us
                local tat = tonumber(redis.call('GET', KEYS[i])) or now_us
                local new_tat = math.max(now_us, tat) + (cost * emission_us)
                local allow_at = new_tat - limit_offset
                local reset_us = math.max(0, tat - now_us)

                if now_us < allow_at then
                    local retry_us = allow_at - now_us
                    if retry_us > worst_retry_us then
                        worst_retry_us = retry_us
                        worst_reset_us = reset_us
                        rejected_idx = i
                    end
                end
                states[i] = {
                    new_tat = new_tat,
                    limit_offset = limit_offset,
                    emission_us = emission_us,
                    burst = burst
                }
            end

            if rejected_idx > 0 then
                local s = states[rejected_idx]
                return {0, s.burst, 0, worst_reset_us, worst_retry_us}
            end

            local min_remaining = 999999999
            local report_limit = states[1].burst
            local report_reset_us = 0

            for i = 1, num_keys do
                local s = states[i]
                local ttl_ms = math.max(1000, math.ceil((s.new_tat - now_us) / 1000))
                redis.call('SET', KEYS[i], s.new_tat, 'PX', ttl_ms)
                local rem = math.floor((now_us + s.limit_offset - s.new_tat) / s.emission_us)
                local rst = s.new_tat - now_us
                if rem < min_remaining then
                    min_remaining = rem
                    report_limit = s.burst
                    report_reset_us = rst
                end
            end

            return {1, report_limit, math.max(0, min_remaining), report_reset_us, 0}
            "#,
        )
    })
}

/// Atomic pop of expired members from a ZSET scored by epoch milliseconds.
/// KEYS[1] = zset key, ARGV[1] = now_ms, ARGV[2] = limit
pub fn pop_expired_zset_script() -> &'static Script {
    static SCRIPT: OnceLock<Script> = OnceLock::new();
    SCRIPT.get_or_init(|| {
        Script::new(
            r#"
            local items = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
            if #items > 0 then
                redis.call('ZREM', KEYS[1], unpack(items))
            end
            return items
            "#,
        )
    })
}
