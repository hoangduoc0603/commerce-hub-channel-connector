package io.github.hoangduoc0603.commercehub.connector.adapter.out.shopee;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;

import io.github.hoangduoc0603.commercehub.connector.application.CallDeadline;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceUnavailableException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetrics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

// Lớp chịu lỗi quanh mọi lời gọi tới Shopee (case 7). Từ ngoài vào trong, mỗi lời gọi đi qua:
//
//   1. Hạn chót của việc (CallDeadline): không còn đủ một lần trọn timeout thì không gửi nữa.
//   2. Vòng thử lại tự viết: chỉ lỗi tạm thời, tối đa maxAttempts, chờ có jitter, phải còn ngân sách (RetryBudget) và
//      còn đủ thời gian trước hạn chót cho thêm một lần trọn timeout.
//   3. Circuit breaker (Resilience4j) của NHÓM endpoint: mở thì thất bại ngay, không tạo request.
//   4. HTTP với connect timeout và read timeout (ShopeeClient).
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

    ShopeeResilience(ShopeeProperties properties, MeterRegistry meters, Clock clock) {
        this.clock = clock;
        CircuitBreakerRegistry registry = CircuitBreakerRegistry.ofDefaults();
        // resilience4j_circuitbreaker_state{name="shopee-orders",state="open"} và các bộ đếm lời gọi theo kết quả.
        TaggedCircuitBreakerMetrics.ofCircuitBreakerRegistry(registry).bindTo(meters);
        this.orders = new Guard("shopee-orders", properties.orders(), properties.readTimeout(), registry, meters);
        this.auth = new Guard("shopee-auth", properties.auth(), properties.readTimeout(), registry, meters);
    }

    <T> T orders(Supplier<T> call) {
        return orders.call(call);
    }

    <T> T auth(Supplier<T> call) {
        return auth.call(call);
    }

    // Đưa breaker về CLOSED và nạp đầy ngân sách. Cho test (mỗi test bắt đầu như một tiến trình mới) và cho thao tác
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
                    .ignoreExceptions(ShopeeApiException.class)
                    .build());
            this.breaker.getEventPublisher().onStateTransition(event ->
                    log.warn("Circuit breaker {}: {}", name, event.getStateTransition()));
            this.budget = new RetryBudget(config.retryBudgetRatio(), config.retryBudgetMax());
            this.retried = retries(meters, "retried");
            this.budgetExhausted = retries(meters, "budget_exhausted");
            this.deadlineReached = retries(meters, "deadline");
        }

        private Counter retries(MeterRegistry meters, String outcome) {
            return Counter.builder("connector.marketplace.retries")
                    .description("Lần thử lại lời gọi sàn: đã thử lại, hoặc lý do không thử lại")
                    .tag("group", name).tag("outcome", outcome)
                    .register(meters);
        }

        <T> T call(Supplier<T> call) {
            budget.onCall();
            for (int attempt = 1; ; attempt++) {
                // Không bắt đầu một lần gửi mà timeout của nó có thể vượt hạn chót: lỡ chạm timeout thì việc quá lease.
                if (remaining().map(r -> r.compareTo(readTimeout) < 0).orElse(false)) {
                    deadlineReached.increment();
                    throw new MarketplaceUnavailableException("Shopee " + name + ": job deadline reached");
                }
                try {
                    return breaker.executeSupplier(call);
                } catch (CallNotPermittedException e) {
                    throw new MarketplaceUnavailableException("Shopee " + name + ": circuit breaker is open", e);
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
            throw new MarketplaceUnavailableException("Interrupted while waiting to retry");
        }
    }
}
