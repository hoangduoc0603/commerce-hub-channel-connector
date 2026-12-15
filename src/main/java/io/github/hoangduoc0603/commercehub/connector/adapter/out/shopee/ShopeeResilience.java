package io.github.hoangduoc0603.commercehub.connector.adapter.out.shopee;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;

import io.github.hoangduoc0603.commercehub.connector.adapter.out.ratelimit.RedisRateLimiter;
import io.github.hoangduoc0603.commercehub.connector.adapter.out.ratelimit.RedisRateLimiter.Denied;
import io.github.hoangduoc0603.commercehub.connector.adapter.out.ratelimit.RedisRateLimiter.Granted;
import io.github.hoangduoc0603.commercehub.connector.adapter.out.ratelimit.RedisRateLimiter.Limit;
import io.github.hoangduoc0603.commercehub.connector.application.CallDeadline;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceRateLimitedException;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceUnavailableException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetrics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

// Lớp chịu lỗi quanh mọi lời gọi tới Shopee (case 7, case 8). Từ ngoài vào trong, mỗi lời gọi đi qua:
//
//   1. Hạn chót của việc (CallDeadline): không còn đủ một lần trọn timeout thì không gửi nữa.
//   2. Vòng thử lại tự viết: chỉ lỗi tạm thời, tối đa maxAttempts, chờ có jitter, phải còn ngân sách (RetryBudget) và
//      còn đủ thời gian trước hạn chót cho thêm một lần trọn timeout.
//   3. Bộ giới hạn tốc độ của Shop × nhóm (RedisRateLimiter, case 8): giữ chỗ trong hạn mức chung của mọi instance,
//      chờ nếu chỗ ở gần; chỗ ở xa hơn maxWait thì ném MarketplaceRateLimitedException để hàng đợi hẹn lại.
//   4. Circuit breaker (Resilience4j) của NHÓM endpoint: mở thì thất bại ngay, không tạo request.
//   5. HTTP với connect timeout và read timeout (ShopeeClient).
//
// Mỗi lần gửi, kể cả lần thử lại, tiêu một chỗ trong hạn mức: sàn đếm request, không đếm lời gọi.
// Bộ giới hạn đứng NGOÀI breaker: chờ chỗ xong mới xin phép breaker, để thời gian chờ không bị tính là lời gọi chậm
// và không giữ lượt thử của breaker đang HALF_OPEN.
// Sàn trả 429 (ShopeeThrottledException): ghi Retry-After vào bộ giới hạn để MỌI instance cùng ngừng gọi Shop đó, rồi
// ném MarketplaceRateLimitedException. Không thử lại (gửi vào Shop đang bị chặn là thứ Shopee phạt, N8), không tính
// vào breaker (429 của một Shop không phải sàn sập), không tiêu retry budget.
//
// Breaker nằm TRONG vòng thử lại: mỗi lần gửi là một mẫu của breaker, và breaker mở giữa chừng thì lần thử lại sau bị
// chặn ngay (CallNotPermittedException không được thử lại).
// Phạm vi: một breaker cho mỗi nhóm endpoint của sàn, không cho cả sàn (API đơn hỏng không chặn refresh token, N7),
// không cho từng Shop (sàn sập thì 5.000 breaker theo Shop phải hỏng lần lượt từng cái, N8).
// Chỉ lỗi phía sàn (MarketplaceUnavailableException) làm breaker xấu đi. Lỗi của request hay của Shop
// (ShopeeApiException: token bị thu hồi, tham số sai) bị bỏ qua, không tính là lỗi cũng không tính là thành công.
@Component
public class ShopeeResilience {

    private static final Logger log = LoggerFactory.getLogger(ShopeeResilience.class);

    private final Guard orders;
    private final Guard auth;
    private final Clock clock;
    private final RedisRateLimiter limiter;

    ShopeeResilience(ShopeeProperties properties, RedisRateLimiter limiter, MeterRegistry meters, Clock clock) {
        this.clock = clock;
        this.limiter = limiter;
        CircuitBreakerRegistry registry = CircuitBreakerRegistry.ofDefaults();
        // resilience4j_circuitbreaker_state{name="shopee-orders",state="open"} và các bộ đếm lời gọi theo kết quả.
        TaggedCircuitBreakerMetrics.ofCircuitBreakerRegistry(registry).bindTo(meters);
        this.orders = new Guard("shopee-orders", properties.orders(), properties.readTimeout(), registry, meters);
        this.auth = new Guard("shopee-auth", properties.auth(), properties.readTimeout(), registry, meters);
    }

    <T> T orders(long shopId, Supplier<T> call) {
        return orders.call(shopId, call);
    }

    <T> T auth(long shopId, Supplier<T> call) {
        return auth.call(shopId, call);
    }

    // Đưa breaker về CLOSED và nạp đầy ngân sách. Không chạm hạn mức trong Redis: đó là trạng thái của sàn, không của
    // tiến trình. Cho test (mỗi test bắt đầu như một tiến trình mới) và cho thao tác
    // vận hành khi đã biết chắc sàn khỏe lại.
    public void reset() {
        orders.reset();
        auth.reset();
    }

    private final class Guard {

        private final String name;
        private final ShopeeProperties.Group config;
        private final Duration readTimeout;
        private final CircuitBreaker breaker;
        private final RetryBudget budget;
        private final Counter retried;
        private final Counter budgetExhausted;
        private final Counter deadlineReached;
        private final Limit limit;
        private final ShopeeProperties.RateLimit rateLimit;
        private final Counter permitsImmediate;
        private final Counter permitsWaited;
        private final Counter permitsDenied;
        private final Timer permitWait;
        private final Counter throttled;

        Guard(String name, ShopeeProperties.Group config, Duration readTimeout, CircuitBreakerRegistry registry,
              MeterRegistry meters) {
            this.name = name;
            this.config = config;
            this.readTimeout = readTimeout;
            ShopeeProperties.Breaker b = config.breaker();
            this.breaker = registry.circuitBreaker(name, CircuitBreakerConfig.custom()
                    .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                    .slidingWindowSize(b.slidingWindow())
                    .minimumNumberOfCalls(b.minimumCalls())
                    .failureRateThreshold(b.failureRatePercent())
                    .slowCallDurationThreshold(b.slowCall())
                    .slowCallRateThreshold(b.slowCallRatePercent())
                    .waitDurationInOpenState(b.openWait())
                    .permittedNumberOfCallsInHalfOpenState(b.halfOpenCalls())
                    .recordExceptions(MarketplaceUnavailableException.class)
                    // 429 (case 8) cũng là chuyện của một Shop, không phải của sàn.
                    .ignoreExceptions(ShopeeApiException.class, ShopeeThrottledException.class)
                    .build());
            this.breaker.getEventPublisher().onStateTransition(event ->
                    log.warn("Circuit breaker {}: {}", name, event.getStateTransition()));
            this.budget = new RetryBudget(config.retryBudgetRatio(), config.retryBudgetMax());
            this.retried = retries(meters, "retried");
            this.budgetExhausted = retries(meters, "budget_exhausted");
            this.deadlineReached = retries(meters, "deadline");
            this.rateLimit = config.rateLimit();
            this.limit = new Limit(rateLimit.perSecond(), rateLimit.burst());
            // Không gắn nhãn Shop: 5.000 Shop là 5.000 chuỗi metric. Shop nào bị giới hạn thì đọc log.
            this.permitsImmediate = permits(meters, "immediate");
            this.permitsWaited = permits(meters, "waited");
            this.permitsDenied = permits(meters, "denied");
            this.permitWait = Timer.builder("connector.ratelimit.wait")
                    .description("Thời gian chờ chỗ trong hạn mức trước khi gửi request tới sàn")
                    .tag("group", name)
                    .register(meters);
            this.throttled = Counter.builder("connector.marketplace.throttled")
                    .description("Số lần sàn trả 429 (N8: dưới 1% số request)")
                    .tag("group", name)
                    .register(meters);
        }

        private Counter permits(MeterRegistry meters, String outcome) {
            return Counter.builder("connector.ratelimit.permits")
                    .description("Lần xin chỗ trong hạn mức của Shop: có ngay, phải chờ, hay trả việc về hàng đợi")
                    .tag("group", name).tag("outcome", outcome)
                    .register(meters);
        }

        private Counter retries(MeterRegistry meters, String outcome) {
            return Counter.builder("connector.marketplace.retries")
                    .description("Lần thử lại lời gọi sàn: đã thử lại, hoặc lý do không thử lại")
                    .tag("group", name).tag("outcome", outcome)
                    .register(meters);
        }

        <T> T call(long shopId, Supplier<T> call) {
            // Hash tag {…}: ở Redis Cluster, cả khóa nằm trên một slot. Script chỉ chạm một khóa nên chưa cần, nhưng
            // thêm khóa thứ hai cho cùng Shop sau này thì phải cùng slot.
            String key = "connector:ratelimit:{" + name + ":" + shopId + "}";
            budget.onCall();
            for (int attempt = 1; ; attempt++) {
                // Không bắt đầu một lần gửi mà timeout của nó có thể vượt hạn chót: lỡ chạm timeout thì việc quá lease.
                if (remaining().map(r -> r.compareTo(readTimeout) < 0).orElse(false)) {
                    deadlineReached.increment();
                    throw new MarketplaceUnavailableException("Shopee " + name + ": job deadline reached");
                }
                awaitPermit(key, shopId);
                try {
                    return breaker.executeSupplier(call);
                } catch (CallNotPermittedException e) {
                    throw new MarketplaceUnavailableException("Shopee " + name + ": circuit breaker is open", e);
                } catch (ShopeeThrottledException e) {
                    throttled.increment();
                    Duration retryAfter = e.retryAfter() != null ? e.retryAfter() : rateLimit.defaultRetryAfter();
                    limiter.penalize(key, limit, retryAfter);
                    log.warn("Shopee {} throttled shop {} (HTTP 429), no call to it for {} ms", name, shopId,
                            retryAfter.toMillis());
                    throw new MarketplaceRateLimitedException(
                            "Shopee " + name + ": shop " + shopId + " is rate limited by the marketplace", retryAfter);
                } catch (MarketplaceUnavailableException e) {
                    Duration wait = backoff(attempt);
                    if (!mayRetry(attempt, wait)) {
                        throw e;
                    }
                    retried.increment();
                    log.info("Shopee {} attempt {} failed, retrying in {} ms: {}", name, attempt, wait.toMillis(),
                            e.getMessage());
                    sleep(wait);
                }
            }
        }

        // Giữ một chỗ trong hạn mức của Shop rồi chờ tới chỗ đó. Chờ tối đa maxWait, và không quá phần hạn chót còn
        // lại sau khi chừa một lần trọn timeout. Xa hơn thì không giữ chỗ: ném để hàng đợi hẹn lại đúng lúc có chỗ,
        // trả slot cho Shop khác (N7).
        private void awaitPermit(String key, long shopId) {
            Duration maxWait = rateLimit.maxWait();
            Optional<Duration> remaining = remaining();
            if (remaining.isPresent()) {
                Duration left = remaining.get().minus(readTimeout);
                if (left.compareTo(maxWait) < 0) {
                    maxWait = left.isNegative() ? Duration.ZERO : left;
                }
            }
            switch (limiter.reserve(key, limit, maxWait)) {
                case Granted(Duration delay) when delay.isZero() -> permitsImmediate.increment();
                case Granted(Duration delay) -> {
                    permitsWaited.increment();
                    permitWait.record(delay);
                    sleep(delay);
                }
                case Denied(Duration retryAfter) -> {
                    permitsDenied.increment();
                    throw new MarketplaceRateLimitedException(
                            "Shopee " + name + ": shop " + shopId + " has no quota left within " + maxWait.toMillis()
                                    + " ms", retryAfter);
                }
            }
        }

        // Thứ tự có chủ ý: ngân sách là thứ cuối cùng được tiêu, để không mất lượt cho lần thử lại không xảy ra.
        private boolean mayRetry(int attempt, Duration wait) {
            if (attempt >= config.maxAttempts()) {
                return false;
            }
            // Còn đủ cho thời gian chờ cộng một lần trọn timeout; không thì lần thử lại chỉ làm việc quá lease.
            Optional<Duration> remaining = remaining();
            if (remaining.isPresent() && remaining.get().compareTo(wait.plus(readTimeout)) < 0) {
                deadlineReached.increment();
                return false;
            }
            if (!budget.tryRetry()) {
                budgetExhausted.increment();
                return false;
            }
            return true;
        }

        // Exponential backoff với jitter "equal": [w/2, w]. Không jitter thì các việc lỗi cùng lúc thử lại cùng lúc.
        private Duration backoff(int attempt) {
            long base = config.retryWait().toMillis() << Math.min(attempt - 1, 10);
            return Duration.ofMillis(base / 2 + ThreadLocalRandom.current().nextLong(base / 2 + 1));
        }

        private Optional<Duration> remaining() {
            Instant now = clock.instant();
            return CallDeadline.current().map(deadline -> Duration.between(now, deadline));
        }

        void reset() {
            breaker.reset();
            budget.reset();
        }
    }

    private static void sleep(Duration wait) {
        try {
            Thread.sleep(wait);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new MarketplaceUnavailableException("Interrupted while waiting");
        }
    }
}
