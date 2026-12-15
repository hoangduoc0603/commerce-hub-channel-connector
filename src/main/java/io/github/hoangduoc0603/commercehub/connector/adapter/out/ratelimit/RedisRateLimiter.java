package io.github.hoangduoc0603.commercehub.connector.adapter.out.ratelimit;

import java.time.Duration;
import java.util.List;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

// Bộ giới hạn tốc độ dùng chung cho mọi instance (case 8, N8). Thuật toán GCRA chạy trong Redis bằng script Lua
// (scripts/gcra-*.lua): mỗi khóa (một Shop × nhóm endpoint) chỉ là một số, TAT. Instance nào cũng hỏi cùng một khóa,
// nên tổng request của mọi instance nằm trong hạn mức, không phải mỗi instance một hạn mức.
//
// "Giữ chỗ": khi phải chờ, script vẫn ghi nhận request và trả thời gian chờ; nơi gọi ngủ đúng chừng đó rồi gửi, không
// hỏi lại. Nhờ vậy không có vòng "hỏi → bị từ chối → ngủ → hỏi lại" tốn lệnh Redis, và ai hỏi trước được đi trước.
// Chờ lâu hơn maxWait thì không giữ chỗ: nơi gọi trả việc về hàng đợi thay vì ngồi giữ slot.
//
// Redis lỗi (mất kết nối, quá timeout): cho qua (fail open) và đếm connector_ratelimit_errors_total. Lý do: chặn hết
// mọi lời gọi sàn khi Redis sập là tự gây ra sự cố lớn hơn; sàn vẫn có hạn mức riêng và trả 429, và lớp chịu lỗi vẫn
// hoãn đúng Shop bị 429 theo Retry-After ở tầng hàng đợi (PostgreSQL), chỉ mất phần chia sẻ giữa các instance.
@Component
public class RedisRateLimiter {

    private static final Logger log = LoggerFactory.getLogger(RedisRateLimiter.class);

    // RedisScript gửi EVALSHA trước (Redis đã cache script theo SHA1), lỗi NOSCRIPT thì gửi EVAL kèm nội dung: script
    // chỉ đi qua mạng lần đầu.
    @SuppressWarnings("rawtypes")
    private static final RedisScript<List> RESERVE =
            RedisScript.of(new ClassPathResource("scripts/gcra-reserve.lua"), List.class);
    private static final RedisScript<Long> PENALIZE =
            RedisScript.of(new ClassPathResource("scripts/gcra-penalize.lua"), Long.class);

    private final StringRedisTemplate redis;
    private final Counter errors;

    RedisRateLimiter(StringRedisTemplate redis, MeterRegistry meters) {
        this.redis = redis;
        this.errors = Counter.builder("connector.ratelimit.errors")
                .description("Lần gọi Redis của bộ giới hạn bị lỗi; khi đó lời gọi sàn được cho qua (fail open)")
                .register(meters);
    }

    // Hạn mức: perSecond request mỗi giây ở nhịp đều, tối đa burst request liền nhau sau khi nghỉ.
    public record Limit(double perSecond, int burst) {

        public Limit {
            if (perSecond <= 0 || burst < 1) {
                throw new IllegalArgumentException("Invalid limit " + perSecond + "/s, burst " + burst);
            }
        }

        long intervalMicros() {
            return Math.round(1_000_000 / perSecond);
        }
    }

    public sealed interface Decision {
    }

    // Đã giữ chỗ: gửi sau khi chờ delay (có thể bằng 0).
    public record Granted(Duration delay) implements Decision {
    }

    // Không giữ chỗ: sớm nhất sau retryAfter mới có chỗ.
    public record Denied(Duration retryAfter) implements Decision {
    }

    public Decision reserve(String key, Limit limit, Duration maxWait) {
        List<?> result;
        try {
            result = redis.execute(RESERVE, List.of(key), Long.toString(limit.intervalMicros()),
                    Integer.toString(limit.burst()), Long.toString(micros(maxWait)));
        } catch (RuntimeException e) {
            errors.increment();
            log.warn("Rate limiter unavailable for {}, letting the call through: {}", key, e.toString());
            return new Granted(Duration.ZERO);
        }
        if (result == null || result.size() != 2) {
            throw new IllegalStateException("Unexpected reply from gcra-reserve.lua: " + result);
        }
        Duration wait = Duration.ofNanos(((Number) result.get(1)).longValue() * 1_000);
        return ((Number) result.get(0)).longValue() == 1 ? new Granted(wait) : new Denied(wait);
    }

    // Sàn đã trả 429: không ai được gọi khóa này trước retryAfter.
    public void penalize(String key, Limit limit, Duration retryAfter) {
        try {
            redis.execute(PENALIZE, List.of(key), Long.toString(limit.intervalMicros()),
                    Integer.toString(limit.burst()), Long.toString(micros(retryAfter)));
        } catch (RuntimeException e) {
            errors.increment();
            log.warn("Could not record Retry-After for {}: {}", key, e.toString());
        }
    }

    private static long micros(Duration duration) {
        return Math.max(0, duration.toNanos() / 1_000);
    }
}
