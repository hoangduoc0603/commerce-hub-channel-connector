package io.github.hoangduoc0603.commercehub.connector;

import static io.github.hoangduoc0603.commercehub.connector.ConnectorDb.micros;
import static io.github.hoangduoc0603.commercehub.connector.FakeShopeeServer.Group.ORDER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.hoangduoc0603.commercehub.connector.ConnectorDb.Cursor;
import io.github.hoangduoc0603.commercehub.connector.ConnectorDb.ShopRow;
import io.github.hoangduoc0603.commercehub.connector.application.port.in.WebhookWorker;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.core.env.Environment;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.kafka.KafkaContainer;

// Case 8: rate limit phân tán theo Shop × nhóm endpoint, 429 và Retry-After (N8, N7, SIM-16). docs/cases/08-rate-limit.md.
// Seam như case 7: SyncWorker.runDueOnce và WebhookWorker.processDueOnce → adapter Shopee thật → HTTP →
// FakeShopeeServer có hạn mức theo Shop × nhóm. Kết quả đọc ở bộ đếm 429 và cờ "app bị hạn chế" của sàn giả, dòng
// sync_cursor, webhook_inbox và topic channel.orders. Test không biết bộ giới hạn nằm ở đâu, tên gì, khóa Redis ra sao.
// Hai instance thật: SecondInstance là một ApplicationContext riêng, dùng chung PostgreSQL, Kafka, Redis và sàn giả.
class MarketplaceRateLimitTests extends ShopeeTestSupport {

    // Hạn mức của sàn giả cho Shop đang thử: 3 request/s, burst 3 (token bucket của sàn, xem FakeShopeeServer). Chủ repo
    // chọn hạn mức của connector ở cấu hình test sao cho các test dưới đạt; giá trị production chọn riêng (AS-08).
    static final double SHOP_QUOTA = 3;
    // Một vòng nhận việc phải xong trong chừng này. Hạn chót của việc là 80% lease 5 s.
    static final Duration RUN_LIMIT = Duration.ofSeconds(6);
    // Shop khỏe phải xong trong chừng này dù có Shop đang bị sàn chặn chiếm chỗ trong hàng đợi.
    static final Duration HEALTHY_SHOPS_DEADLINE = Duration.ofMillis(1500);
    static final Duration SLACK = Duration.ofSeconds(1);

    @Autowired
    Environment environment;

    @Autowired
    KafkaContainer kafka;

    @Autowired
    @Qualifier("redis")
    GenericContainer<?> redis;

    ShopeePusher pusher;

    @BeforeEach
    void pusher() {
        pusher = new ShopeePusher(port);
    }

    // ---- Hạn mức theo Shop ----

    // Shop kéo một cửa sổ 300 đơn: 3 trang get_order_list + 6 lô get_order_detail = 9 request, trong khi sàn cho 3
    // request/s. Gửi dồn một lúc thì 6 request bị 429; việc lỗi, lùi lịch, rồi lần sau lại dồn như vậy. Việc phải tự
    // giãn request để không bị 429 lần nào, và vẫn xong trong một lần chạy.
    @Test
    void N8_jobStaysWithinTheShopQuota() {
        Instant checkpoint = micros(now().minus(Duration.ofMinutes(3)));
        ShopRow shop = connectForOrders(checkpoint);
        shopee.seedOrders(shopeeId(shop), 300, checkpoint.minusSeconds(60), now().minusSeconds(10));
        shopee.quota(shopeeId(shop), ORDER, SHOP_QUOTA);

        assertThat(runOnce(RUN_LIMIT)).isEqualTo(1);

        assertThat(shopee.rejected(ORDER)).as("429 của sàn").isEmpty();
        assertThat(db.cursor(shop.shopId()).checkpoint()).as("việc xong ngay lần chạy này").isAfter(checkpoint);
        assertThat(topic.forShop(shop.shopId())).hasSize(300);
        assertThat(shopee.requests(ORDER)).as("3 list + 6 detail, không gửi lại").hasSize(9);
    }

    // Hạn mức là của Shop trên sàn, không phải của từng pod. Instance A kéo đơn định kỳ của Shop (5 request) đúng lúc
    // instance B xử lý 40 webhook của cùng Shop (4 lô get_order_detail). Mỗi instance tự giữ hạn mức trong bộ nhớ thì
    // mỗi bên tưởng còn đủ 3 request/s, sàn nhận gấp đôi và trả 429. Tổng của hai instance phải nằm trong hạn mức.
    @Test
    void N8_twoInstancesShareOneShopQuota() throws Exception {
        Instant checkpoint = micros(now().minus(Duration.ofMinutes(3)));
        ShopRow shop = connectForOrders(checkpoint);
        List<String> seeded = shopee.seedOrders(shopeeId(shop), 150, checkpoint.minusSeconds(60),
                now().minusSeconds(10));
        for (String orderSn : seeded.subList(0, 40)) {
            assertThat(pusher.orderStatus(shopeeId(shop), orderSn, "READY_TO_SHIP", now()).status()).isEqualTo(200);
        }
        shopee.quota(shopeeId(shop), ORDER, SHOP_QUOTA);

        try (SecondInstance b = SecondInstance.start(environment, kafka, redis, shopee)) {
            CountDownLatch go = new CountDownLatch(1);
            FutureTask<Integer> syncOnA = new FutureTask<>(() -> {
                go.await();
                return worker.runDueOnce(A);
            });
            FutureTask<Integer> webhooksOnB = new FutureTask<>(() -> {
                go.await();
                return drain(b.webhookWorker(), SecondInstance.B);
            });
            Thread.ofVirtual().start(syncOnA);
            Thread.ofVirtual().start(webhooksOnB);
            go.countDown();
            assertThat(syncOnA.get(RUN_LIMIT.toMillis(), TimeUnit.MILLISECONDS)).isEqualTo(1);
            assertThat(webhooksOnB.get(RUN_LIMIT.multipliedBy(2).toMillis(), TimeUnit.MILLISECONDS)).isEqualTo(40);
        }

        assertThat(shopee.rejected(ORDER)).as("429 của sàn").isEmpty();
        assertThat(db.cursor(shop.shopId()).checkpoint()).isAfter(checkpoint);
        assertThat(db.inbox(shop.shopId())).hasSize(40).allSatisfy(row -> assertThat(row.status()).isEqualTo("Done"));
    }

    // ---- 429 và Retry-After ----

    // Sàn chặn Shop 3 s (Retry-After: 3). Instance A gặp 429 khi kéo đơn. Trong 3 s đó, không lời gọi nào của Shop này
    // được tới sàn: không phải lần thử lại của A, cũng không phải webhook mà instance B xử lý cho cùng Shop. Gửi vào sàn
    // đang chặn là đúng kiểu "retry dồn dập" mà Shopee phạt bằng cách hạn chế cả app (N8). Hết chặn thì B làm tiếp được.
    @Test
    void N8_retryAfterIsHonouredByEveryInstance() {
        Instant checkpoint = micros(now().minus(Duration.ofMinutes(3)));
        ShopRow shop = connectForOrders(checkpoint);
        List<String> seeded = shopee.seedOrders(shopeeId(shop), 1, checkpoint.minusSeconds(60), now().minusSeconds(10));
        Instant blockedUntil = now().plusSeconds(3);
        shopee.block(shopeeId(shop), ORDER, Duration.ofSeconds(3));

        assertThat(runOnce(RUN_LIMIT)).isEqualTo(1);
        assertThat(shopee.requests(ORDER, shopeeId(shop))).as("A không gửi lại trong lúc bị chặn").hasSize(1);
        assertThat(db.cursor(shop.shopId()).checkpoint()).isEqualTo(checkpoint);

        assertThat(pusher.orderStatus(shopeeId(shop), seeded.getFirst(), "READY_TO_SHIP", now()).status())
                .isEqualTo(200);
        try (SecondInstance b = SecondInstance.start(environment, kafka, redis, shopee)) {
            WebhookWorker onB = b.webhookWorker();
            if (now().isBefore(blockedUntil.minusMillis(500))) {
                assertThat(within(RUN_LIMIT, "B while blocked", () -> onB.processDueOnce(SecondInstance.B)))
                        .isEqualTo(1);
                assertThat(shopee.requests(ORDER, shopeeId(shop))).as("B biết Shop đang bị chặn").hasSize(1);
            }

            await().atMost(Duration.ofSeconds(10)).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
                assertThat(now()).isAfter(blockedUntil);
                db.makeInboxDue(shop.shopId());
                within(RUN_LIMIT, "B after the block", () -> onB.processDueOnce(SecondInstance.B));
                assertThat(db.inbox(shop.shopId())).singleElement()
                        .satisfies(row -> assertThat(row.status()).isEqualTo("Done"));
            });
        }
        assertThat(topic.forShop(shop.shopId())).isNotEmpty();
        assertThat(shopee.rejected(ORDER)).as("chỉ lần 429 đầu tiên").hasSize(1);
        assertThat(shopee.restricted()).isFalse();
    }

    // Sàn chặn Shop 60 s. Việc ORDER không được tới hạn lại trước khi hết chặn: backoff của hàng đợi (30 s ở lần lỗi
    // đầu) ngắn hơn, và lần chạy đó chỉ để nhận thêm một 429.
    @Test
    void N8_jobIsNotDueAgainBeforeRetryAfter() {
        Instant checkpoint = micros(now().minus(Duration.ofMinutes(3)));
        ShopRow shop = connectForOrders(checkpoint);
        Instant blockedUntil = now().plusSeconds(60);
        shopee.block(shopeeId(shop), ORDER, Duration.ofSeconds(60));

        assertThat(runOnce(RUN_LIMIT)).isEqualTo(1);

        Cursor cursor = db.cursor(shop.shopId());
        assertThat(cursor.leaseOwner()).isNull();
        assertThat(cursor.nextRunAt()).isAfterOrEqualTo(blockedUntil.minus(SLACK));
        assertThat(shopee.requests(ORDER, shopeeId(shop))).hasSize(1);
    }

    // Mười Shop bị sàn chặn cùng lúc (hạn mức riêng của từng Shop). Đó không phải dấu hiệu API đơn của Shopee sập: breaker
    // của nhóm đơn không được mở, và Shop khỏe vẫn gọi được sàn. (Case 7 đang tính 429 là lỗi tạm thời của sàn.)
    @Test
    void N8_rateLimitedShopsDoNotOpenTheBreaker() {
        Instant checkpoint = micros(now().minus(Duration.ofMinutes(3)));
        for (int i = 0; i < 10; i++) {
            ShopRow blocked = connectForOrders(checkpoint);
            shopee.block(shopeeId(blocked), ORDER, Duration.ofSeconds(30));
        }
        assertThat(runUntilIdle(Duration.ofSeconds(20))).isEqualTo(10);

        ShopRow healthy = connectForOrders(checkpoint);
        shopee.seedOrders(shopeeId(healthy), 2, checkpoint.minusSeconds(60), now().minusSeconds(10));
        assertThat(runOnce(RUN_LIMIT)).isEqualTo(1);

        assertThat(shopee.requests(ORDER, shopeeId(healthy))).isNotEmpty();
        assertThat(db.cursor(healthy.shopId()).checkpoint()).isAfter(checkpoint);
        assertThat(topic.forShop(healthy.shopId())).hasSize(2);
        assertThat(shopee.restricted()).isFalse();
    }

    // ---- Fairness giữa Shop ----

    // Ba Shop bị sàn chặn 30 s; connector đã biết (mỗi Shop đã nhận một 429). Chúng lại tới hạn trước ba Shop khỏe (như
    // khi có webhook hay ai đó bấm "đồng bộ ngay"); mỗi vòng instance nhận 3 việc. Shop bị chặn không được giữ slot để
    // ngồi chờ hết Retry-After: Shop khỏe phải xong gần như ngay, và Shop bị chặn không gửi thêm request nào.
    // Lúc ra đề, test đỏ vì 429 của ba Shop bị chặn làm breaker của nhóm đơn mở (như test trên).
    @Test
    void N7_blockedShopsDoNotHoldSlotsOfHealthyShops() throws InterruptedException {
        Instant checkpoint = micros(now().minus(Duration.ofMinutes(3)));
        List<ShopRow> blocked = new ArrayList<>();
        for (int i = 0; i < MAX_CONCURRENT; i++) {
            ShopRow shop = connectForOrders(checkpoint);
            shopee.block(shopeeId(shop), ORDER, Duration.ofSeconds(30));
            blocked.add(shop);
        }
        assertThat(runUntilIdle(RUN_LIMIT)).isEqualTo(MAX_CONCURRENT);
        for (ShopRow shop : blocked) {
            db.setNextRunAt(shop.shopId(), "now() - interval '10 minutes'");
        }
        List<ShopRow> healthy = new ArrayList<>();
        for (int i = 0; i < MAX_CONCURRENT; i++) {
            ShopRow shop = connectForOrders(checkpoint);
            shopee.seedOrders(shopeeId(shop), 1, checkpoint.minusSeconds(60), now().minusSeconds(10));
            healthy.add(shop);
        }

        AtomicBoolean running = new AtomicBoolean(true);
        Thread scheduler = Thread.ofVirtual().name("test-scheduler").start(() -> {
            while (running.get()) {
                try {
                    worker.runDueOnce(A);
                    Thread.sleep(50);
                } catch (InterruptedException e) {
                    return;
                } catch (RuntimeException e) {
                    // Như SyncScheduler: một vòng lỗi không làm chết vòng lặp.
                }
            }
        });
        try {
            await().atMost(HEALTHY_SHOPS_DEADLINE).pollInterval(Duration.ofMillis(100)).untilAsserted(() ->
                    assertThat(healthy).allSatisfy(s ->
                            assertThat(db.cursor(s.shopId()).checkpoint()).isAfter(checkpoint)));
            assertThat(blocked).allSatisfy(s -> {
                assertThat(db.cursor(s.shopId()).leaseOwner()).isNull();
                assertThat(shopee.requests(ORDER, shopeeId(s))).as("chỉ lần nhận 429").hasSize(1);
            });
        } finally {
            running.set(false);
            scheduler.join(Duration.ofSeconds(30));
        }
        assertThat(shopee.restricted()).isFalse();
    }

    // Gọi processDueOnce tới khi inbox không còn dòng tới hạn. Trả tổng số dòng đã nhận.
    private static int drain(WebhookWorker webhookWorker, String instanceId) {
        int total = 0;
        int claimed;
        while ((claimed = webhookWorker.processDueOnce(instanceId)) > 0) {
            total += claimed;
        }
        return total;
    }
}
