package io.github.hoangduoc0603.commercehub.connector;

import static org.assertj.core.api.Assertions.fail;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

import com.fasterxml.uuid.Generators;
import io.github.hoangduoc0603.commercehub.connector.ConnectorDb.ShopRow;
import io.github.hoangduoc0603.commercehub.connector.adapter.out.shopee.ShopeeResilience;
import io.github.hoangduoc0603.commercehub.connector.application.CurrentWorkspace;
import io.github.hoangduoc0603.commercehub.connector.application.port.in.SyncWorker;
import io.github.hoangduoc0603.commercehub.connector.application.port.in.WebhookWorker;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.ShopAuthorizationRepository;
import io.github.hoangduoc0603.commercehub.connector.domain.ShopAuthorization;
import io.github.hoangduoc0603.commercehub.connector.domain.TokenGrant;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;

// Chung cho test case 7 và case 6: app thật, adapter Shopee thật qua HTTP tới FakeShopeeServer, PostgreSQL và Kafka
// thật. Context riêng (container riêng) với các test dùng sàn giả ở cổng (SyncTestSupport). RANDOM_PORT: case 6 gửi
// webhook vào endpoint thật qua HTTP, như Shopee.
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import({TestcontainersConfiguration.class, FakeShopeeConfiguration.class})
abstract class ShopeeTestSupport {

    static final String A = "instance-a";
    // Khớp src/test/resources/config/application.yaml.
    static final int MAX_CONCURRENT = 3;
    static final Duration BACKOFF_INITIAL = Duration.ofSeconds(30);

    private static final AtomicLong SHOP_IDS = new AtomicLong(100_000_000L + (System.nanoTime() % 1_000_000L) * 100);

    @Autowired
    SyncWorker worker;

    @Autowired
    WebhookWorker webhookWorker;

    @LocalServerPort
    int port;

    @Autowired
    FakeShopeeServer shopee;

    @Autowired
    ConnectorDb db;

    @Autowired
    OrderTopicReader topic;

    @Autowired
    ShopAuthorizationRepository authorizations;

    // Breaker và retry budget sống theo tiến trình, mà mọi test dùng chung một context: không đặt lại thì breaker mà
    // test "sàn sập" đã mở sẽ chặn test sau.
    @Autowired
    ShopeeResilience resilience;

    @BeforeEach
    void cleanState() {
        shopee.reset();
        db.truncate();
        resilience.reset();
    }

    // Thả mọi request còn treo để luồng của test trước không chạy lấn sang test sau.
    @AfterEach
    void releaseHangs() {
        shopee.reset();
    }

    // Shop Shopee đã kết nối: token do sàn giả cấp, việc ORDER tới hạn với checkpoint cho trước.
    ShopRow connectForOrders(Instant checkpoint) {
        ShopRow shop = db.connectShop(newWorkspace(), Long.toString(SHOP_IDS.incrementAndGet()), checkpoint);
        storeTokens(shop, shopee.connect(shopeeId(shop), Duration.ofHours(4)));
        return shop;
    }

    // Shop Shopee đã kết nối, access token còn accessExpiresIn, việc TOKEN tới hạn. Không có việc ORDER.
    ShopRow connectForTokens(Duration accessExpiresIn) {
        ShopRow shop = db.shopOnly(newWorkspace(), Long.toString(SHOP_IDS.incrementAndGet()));
        storeTokens(shop, shopee.connect(shopeeId(shop), accessExpiresIn));
        db.addDueTokenCursor(shop);
        return shop;
    }

    private void storeTokens(ShopRow shop, TokenGrant grant) {
        CurrentWorkspace.callIn(shop.workspaceId(), () -> {
            authorizations.create(shop.shopId(), grant);
            return null;
        });
    }

    ShopAuthorization stored(ShopRow shop) {
        return CurrentWorkspace.callIn(shop.workspaceId(), () -> authorizations.find(shop.shopId()).orElseThrow());
    }

    static long shopeeId(ShopRow shop) {
        return Long.parseLong(shop.channelShopId());
    }

    // Một vòng nhận việc của instance A, như SyncScheduler.tick. Quá `limit` thì test đỏ ngay thay vì treo theo sàn;
    // luồng kẹt được thả ở @AfterEach.
    int runOnce(Duration limit) {
        return within(limit, "runDueOnce", () -> worker.runDueOnce(A));
    }

    // Gọi runDueOnce tới khi không còn việc tới hạn (việc lỗi đã lùi lịch). Trả tổng số việc đã chạy.
    int runUntilIdle(Duration limit) {
        return within(limit, "runDueOnce until idle", () -> {
            int total = 0;
            int claimed;
            while ((claimed = worker.runDueOnce(A)) > 0) {
                total += claimed;
            }
            return total;
        });
    }

    // Một lô xử lý webhook inbox của instance A, như WebhookScheduler.tick. Trả số dòng đã nhận.
    int processWebhooks(Duration limit) {
        return within(limit, "processDueOnce", () -> webhookWorker.processDueOnce(A));
    }

    <T> T within(Duration limit, String what, Callable<T> work) {
        FutureTask<T> task = new FutureTask<>(work);
        Thread.ofVirtual().name("test-" + what).start(task);
        try {
            return task.get(limit.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            // Thả request đang treo ở sàn giả rồi chờ luồng kẹt thoát, để nó không chạy lấn sang test sau.
            shopee.reset();
            try {
                task.get(30, TimeUnit.SECONDS);
            } catch (Exception ignored) {
                // Chỉ cần nó dừng.
            }
            return fail("%s did not finish within %s: a call to the marketplace is stuck".formatted(what, limit));
        } catch (ExecutionException e) {
            throw new AssertionError(what + " failed", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    static UUID newWorkspace() {
        return Generators.timeBasedEpochGenerator().generate();
    }

    static Instant now() {
        return Instant.now();
    }
}
