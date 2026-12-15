package io.github.hoangduoc0603.commercehub.connector.adapter.out.ratelimit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.hoangduoc0603.commercehub.connector.adapter.out.ratelimit.RedisRateLimiter.Decision;
import io.github.hoangduoc0603.commercehub.connector.adapter.out.ratelimit.RedisRateLimiter.Denied;
import io.github.hoangduoc0603.commercehub.connector.adapter.out.ratelimit.RedisRateLimiter.Granted;
import io.github.hoangduoc0603.commercehub.connector.adapter.out.ratelimit.RedisRateLimiter.Limit;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;

// Case 8, test cốt lõi của bộ giới hạn: một Redis thật, không Spring. Mỗi RedisRateLimiter có kết nối riêng, như mỗi
// pod một kết nối. Bất biến: trong mọi khoảng thời gian T, số chỗ được cấp cho một khóa không vượt burst + rate × T,
// dù có bao nhiêu instance và luồng cùng hỏi.
class RedisRateLimiterTests {

    private static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7.4-alpine").withExposedPorts(6379);
    private static final List<LettuceConnectionFactory> FACTORIES = new ArrayList<>();

    @BeforeAll
    static void start() {
        REDIS.start();
    }

    @AfterAll
    static void stop() {
        FACTORIES.forEach(LettuceConnectionFactory::destroy);
        REDIS.stop();
    }

    // Một "instance": kết nối riêng tới cùng Redis.
    private static RedisRateLimiter instance(SimpleMeterRegistry meters) {
        return instance(REDIS.getHost(), REDIS.getMappedPort(6379), meters);
    }

    private static RedisRateLimiter instance(String host, int port, SimpleMeterRegistry meters) {
        var factory = new LettuceConnectionFactory(new RedisStandaloneConfiguration(host, port),
                LettuceClientConfiguration.builder().commandTimeout(Duration.ofMillis(500)).build());
        factory.afterPropertiesSet();
        FACTORIES.add(factory);
        return new RedisRateLimiter(new StringRedisTemplate(factory), meters);
    }

    private static String key() {
        return "test:ratelimit:{" + UUID.randomUUID() + "}";
    }

    // Bốn instance × 25 luồng giành một khóa trong 2 s, không chờ (maxWait 0). GET rồi SET từ Java, hay mỗi instance
    // một bucket trong bộ nhớ, sẽ cấp nhiều hơn nhiều.
    @Test
    void N8_manyInstancesAndThreadsNeverExceedTheLimit() throws InterruptedException {
        Limit limit = new Limit(20, 5);
        String key = key();
        List<RedisRateLimiter> instances = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            instances.add(instance(new SimpleMeterRegistry()));
        }
        AtomicInteger granted = new AtomicInteger();
        CountDownLatch go = new CountDownLatch(1);
        Duration run = Duration.ofSeconds(2);
        long start;
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            for (RedisRateLimiter limiter : instances) {
                for (int t = 0; t < 25; t++) {
                    threads.execute(() -> {
                        try {
                            go.await();
                        } catch (InterruptedException e) {
                            return;
                        }
                        long end = System.nanoTime() + run.toNanos();
                        while (System.nanoTime() < end) {
                            if (limiter.reserve(key, limit, Duration.ZERO) instanceof Granted) {
                                granted.incrementAndGet();
                            }
                        }
                    });
                }
            }
            start = System.nanoTime();
            go.countDown();
        }
        double elapsed = (System.nanoTime() - start) / 1e9;
        // Cận trên chặt: burst + rate × thời gian chạy (+1 cho làm tròn ở mép). Cận dưới: không được cấp quá ít.
        assertThat(granted.get()).isLessThanOrEqualTo((int) (limit.burst() + limit.perSecond() * elapsed) + 1)
                .isGreaterThanOrEqualTo((int) (limit.perSecond() * run.toSeconds()) - 2);
    }

    // Giữ chỗ: năm lời hỏi liền nhau với burst 1 nhận năm khe cách nhau đúng một nhịp (100 ms), không ai phải hỏi lại.
    @Test
    void reservationsAreSpacedByTheInterval() {
        RedisRateLimiter limiter = instance(new SimpleMeterRegistry());
        Limit limit = new Limit(10, 1);
        String key = key();
        List<Long> delays = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            delays.add(((Granted) limiter.reserve(key, limit, Duration.ofSeconds(1))).delay().toMillis());
        }
        for (int i = 0; i < 5; i++) {
            assertThat(delays.get(i)).as("lời hỏi %d", i).isCloseTo(i * 100L, within(30L));
        }
    }

    // Chỗ ở xa hơn maxWait thì không giữ: hỏi lại vẫn thấy cùng khoảng chờ, không bị đẩy lùi thêm vì lần hỏi trước.
    @Test
    void deniedRequestsDoNotReserve() {
        RedisRateLimiter limiter = instance(new SimpleMeterRegistry());
        Limit limit = new Limit(1, 1);
        String key = key();
        assertThat(limiter.reserve(key, limit, Duration.ZERO)).isEqualTo(new Granted(Duration.ZERO));

        Decision first = limiter.reserve(key, limit, Duration.ofMillis(100));
        Decision second = limiter.reserve(key, limit, Duration.ofMillis(100));

        assertThat(first).isInstanceOf(Denied.class);
        assertThat(((Denied) first).retryAfter().toMillis()).isCloseTo(1_000L, within(50L));
        assertThat(((Denied) second).retryAfter().toMillis()).isCloseTo(1_000L, within(50L));
    }

    // Sau 429: không ai có chỗ trước Retry-After, kể cả instance khác, và sau đó Shop bắt đầu lại với bucket rỗng
    // (từng request một theo nhịp), không phải cả burst.
    @Test
    void penaltyBlocksEveryInstanceUntilRetryAfterThenRestartsEmpty() {
        RedisRateLimiter a = instance(new SimpleMeterRegistry());
        RedisRateLimiter b = instance(new SimpleMeterRegistry());
        Limit limit = new Limit(10, 5);
        String key = key();

        a.penalize(key, limit, Duration.ofMillis(500));

        Decision denied = b.reserve(key, limit, Duration.ZERO);
        assertThat(((Denied) denied).retryAfter().toMillis()).isCloseTo(500L, within(30L));
        Decision first = b.reserve(key, limit, Duration.ofSeconds(1));
        Decision second = b.reserve(key, limit, Duration.ofSeconds(1));
        assertThat(((Granted) first).delay().toMillis()).isCloseTo(500L, within(30L));
        assertThat(((Granted) second).delay().toMillis()).as("không có burst sau khi bị chặn").isCloseTo(600L,
                within(30L));
    }

    // 429 ngắn tới sau không xóa lệnh chặn dài hơn đã ghi.
    @Test
    void shorterPenaltyDoesNotShortenALongerOne() {
        RedisRateLimiter limiter = instance(new SimpleMeterRegistry());
        Limit limit = new Limit(10, 1);
        String key = key();
        limiter.penalize(key, limit, Duration.ofSeconds(5));
        limiter.penalize(key, limit, Duration.ofSeconds(1));

        Decision decision = limiter.reserve(key, limit, Duration.ZERO);
        assertThat(((Denied) decision).retryAfter().toMillis()).isCloseTo(5_000L, within(50L));
    }

    // Redis không với tới: cho qua (fail open) và đếm lỗi, không ném vào lời gọi sàn.
    @Test
    void unreachableRedisLetsCallsThrough() {
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        RedisRateLimiter limiter = instance("127.0.0.1", 1, meters);

        assertThat(limiter.reserve(key(), new Limit(1, 1), Duration.ZERO)).isEqualTo(new Granted(Duration.ZERO));
        assertThat(meters.counter("connector.ratelimit.errors").count()).isEqualTo(1);
    }
}
