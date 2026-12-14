package io.github.hoangduoc0603.commercehub.connector;

import static io.github.hoangduoc0603.commercehub.connector.ConnectorDb.micros;
import static io.github.hoangduoc0603.commercehub.connector.FakeShopeeServer.Group.AUTH;
import static io.github.hoangduoc0603.commercehub.connector.FakeShopeeServer.Group.ORDER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.hoangduoc0603.commercehub.connector.ConnectorDb.Cursor;
import io.github.hoangduoc0603.commercehub.connector.ConnectorDb.ShopRow;
import io.github.hoangduoc0603.commercehub.connector.ConnectorDb.ShopStatus;
import io.github.hoangduoc0603.commercehub.connector.ConnectorDb.TokenCursor;
import org.junit.jupiter.api.Test;

// Case 7: chịu lỗi khi gọi sàn (N7, N8, N4, BR-10). docs/cases/07-resilience.md.
// Seam: SyncWorker.runDueOnce (như SyncScheduler) → adapter Shopee thật → HTTP → FakeShopeeServer bơm lỗi; kết quả đọc ở
// bộ đếm của sàn giả, dòng sync_cursor, shop_authorization và topic channel.orders. Test chỉ chạm lớp chịu lỗi
// (ShopeeResilience) để đặt lại trạng thái giữa các test, không kiểm bên trong nó.
//
// Mốc thời gian dưới đây là YÊU CẦU ở cấu hình test (src/test/resources/config/application.yaml). Giá trị production
// riêng ở application.yaml, lý do ở docs/cases/07-resilience.md.
class MarketplaceResilienceTests extends ShopeeTestSupport {

    // Một việc (ORDER hoặc TOKEN) gặp sàn treo phải trả slot trong chừng này, kể cả mọi lần thử lại bên trong. Nhỏ hơn
    // lease-ttl (5 s) và refresh-claim-ttl (5 s) của cấu hình test: quá hạn lease thì việc không ghi được kết quả.
    static final Duration JOB_BUDGET = Duration.ofSeconds(4);
    // Sàn sập hoàn toàn: sàn nhận tối đa chừng này request trước khi connector ngừng gọi.
    static final int MAX_REQUESTS_DURING_OUTAGE = 10;
    // Lỗi lẻ tẻ: số request gửi đi không vượt 20% số lời gọi khác nhau, cộng một ít cho lúc khởi động.
    static final double RETRY_RATIO = 0.2;
    static final int RETRY_ALLOWANCE = 3;
    // API đơn treo: việc TOKEN vẫn làm mới xong trong chừng này.
    static final Duration TOKEN_DEADLINE = Duration.ofSeconds(15);
    // Sàn hồi phục: mọi Shop kéo được đơn lại trong chừng này.
    static final Duration RECOVERY_DEADLINE = Duration.ofSeconds(15);
    static final Duration SLACK = Duration.ofSeconds(2);
    static final Duration LEASE_TTL = Duration.ofSeconds(5);

    // ---- Timeout ----

    // Sàn nhận request rồi im lặng (sàn quá tải, kết nối kẹt sau load balancer). Không có timeout thì luồng chờ mãi:
    // slot của instance và lease của việc bị giữ, Shop không tiến lên, và mọi Shop xếp sau cũng vậy.
    @Test
    void N7_hangingOrderApiReleasesTheJobWithinItsTimeBudget() {
        Instant checkpoint = micros(now().minus(Duration.ofMinutes(3)));
        ShopRow shop = connectForOrders(checkpoint);
        shopee.seedOrders(shopeeId(shop), 3, checkpoint.minusSeconds(60), now().minusSeconds(10));
        shopee.hang(ORDER);

        assertThat(runOnce(JOB_BUDGET.plus(SLACK))).isEqualTo(1);

        Cursor cursor = db.cursor(shop.shopId());
        assertThat(cursor.checkpoint()).as("checkpoint không dời khi cửa sổ chưa xong").isEqualTo(checkpoint);
        assertThat(cursor.leaseOwner()).as("việc trả lease bằng retryLater, không đợi lease hết hạn").isNull();
        assertThat(cursor.nextRunAt()).as("việc lùi lịch theo backoff").isAfter(now());
        assertThat(topic.forShop(shop.shopId())).isEmpty();
    }

    // ---- Retry ----

    // Lỗi lẻ tẻ (một 500 error_server giữa 20 trang của cửa sổ kéo bù 1 ngày) không được làm hỏng cả việc: lùi lịch 30 s
    // rồi kéo lại từ đầu cửa sổ tốn hơn nhiều so với thử lại một lời gọi.
    @Test
    void F2_4a_oneTransientErrorIsRetriedWithinTheSameJob() {
        Instant checkpoint = micros(now().minus(Duration.ofMinutes(3)));
        ShopRow shop = connectForOrders(checkpoint);
        List<String> seeded = shopee.seedOrders(shopeeId(shop), 3, checkpoint.minusSeconds(60), now().minusSeconds(10));
        shopee.failNext(ORDER, 1, 500, "error_server");

        assertThat(runOnce(JOB_BUDGET.plus(SLACK))).isEqualTo(1);

        assertThat(db.cursor(shop.shopId()).checkpoint()).as("việc xong ngay lần chạy này").isAfter(checkpoint);
        assertThat(topic.forShop(shop.shopId())).hasSize(seeded.size());
        assertThat(shopee.requests(FakeShopeeServer.LIST_PATH)).as("get_order_list lỗi một lần rồi gửi lại").hasSize(2);
        assertThat(shopee.distinctRequests(ORDER)).as("list + detail").isEqualTo(2);
    }

    // Xanh sẵn; đỏ khi retry mọi lỗi. Lỗi tham số không bao giờ tự hết: gửi lại chỉ tốn hạn mức của Shop (N8).
    @Test
    void F2_4a_permanentErrorIsNotRetried() {
        Instant checkpoint = micros(now().minus(Duration.ofMinutes(3)));
        ShopRow shop = connectForOrders(checkpoint);
        shopee.failNext(ORDER, 1, 400, "error_param");

        assertThat(runOnce(JOB_BUDGET.plus(SLACK))).isEqualTo(1);

        assertThat(shopee.requests(ORDER)).hasSize(1);
        assertThat(db.cursor(shop.shopId()).checkpoint()).isEqualTo(checkpoint);
    }

    // Refresh token xoay vòng (BR-10): sàn đã nhận request, đã cấp cặp mới, nhưng response không về. Gửi lại cùng
    // refresh token chắc chắn bị từ chối ("Invalid refresh_token.") và Shop mất kết nối ngay trong lần chạy này. Lời
    // gọi phải hết giờ, không gửi lại, Shop giữ nguyên, việc TOKEN lùi lịch. (Lần chạy sau vẫn mất kết nối: rủi ro đã
    // chấp nhận ở case 4, test BR10_responseLostAfterTheMarketplaceRotatedDisconnectsTheShop.)
    @Test
    void BR10_refreshThatTimedOutIsNotSentAgain() {
        ShopRow shop = connectForTokens(Duration.ofMinutes(10));
        long version = stored(shop).tokenVersion();
        shopee.hang(AUTH);

        assertThat(runOnce(JOB_BUDGET.plus(SLACK))).isEqualTo(1);

        assertThat(shopee.requests(FakeShopeeServer.REFRESH_PATH)).hasSize(1);
        assertThat(db.shopStatus(shop.shopId())).isEqualTo(new ShopStatus("Active", null));
        assertThat(stored(shop).tokenVersion()).isEqualTo(version);
        assertThat(stored(shop).refreshOwner()).as("quyền refresh được trả").isNull();
        TokenCursor cursor = db.tokenCursor(shop.shopId());
        assertThat(cursor.consecutiveFailures()).isEqualTo(1);
        assertThat(cursor.nextRunAt()).isAfter(now());
    }

    // Sàn chậm nhưng chưa tới timeout (0,9 s mỗi lời gọi, timeout 1 s). Cửa sổ có 400 đơn: 4 trang list + 8 lô detail,
    // tức khoảng 11 s, quá lease 5 s. Không có hạn chót theo việc thì việc chạy hết rồi mới biết đã mất lease: mọi lời
    // gọi vô ích, và instance khác có thể đã nhận lại Shop này. Việc phải dừng gọi sàn trước khi lease hết hạn.
    @Test
    void N7_slowApiStopsTheJobBeforeItsLeaseExpires() {
        Instant checkpoint = micros(now().minus(Duration.ofMinutes(3)));
        ShopRow shop = connectForOrders(checkpoint);
        shopee.seedOrders(shopeeId(shop), 400, checkpoint.minusSeconds(60), now().minusSeconds(10));
        shopee.delay(ORDER, Duration.ofMillis(900));

        assertThat(runOnce(LEASE_TTL.plus(SLACK))).isEqualTo(1);

        Cursor cursor = db.cursor(shop.shopId());
        assertThat(cursor.leaseOwner()).as("việc kịp ghi kết quả trước khi lease hết hạn").isNull();
        assertThat(cursor.checkpoint()).isEqualTo(checkpoint);
        assertThat(cursor.nextRunAt()).isAfter(now());
    }

    // ---- Circuit breaker ----

    // Sàn sập (SIM-17). 20 Shop tới hạn cùng lúc. Gọi tiếp từng Shop chỉ đổ thêm tải lên sàn đang chết và tốn thời
    // gian của slot; sau vài lỗi, các Shop còn lại phải thất bại ngay tại connector, không tạo request.
    @Test
    void N8_fullOutageStopsRequestsAfterAFewFailures() {
        Instant checkpoint = micros(now().minus(Duration.ofMinutes(3)));
        List<ShopRow> shops = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            shops.add(connectForOrders(checkpoint));
        }
        shopee.failAll(ORDER, 500, "error_server");

        assertThat(runUntilIdle(Duration.ofSeconds(20))).as("mỗi Shop được nhận đúng một lần rồi lùi lịch")
                .isEqualTo(20);

        assertThat(shopee.requests(ORDER)).hasSizeLessThanOrEqualTo(MAX_REQUESTS_DURING_OUTAGE);
        assertThat(shops).allSatisfy(shop -> {
            Cursor cursor = db.cursor(shop.shopId());
            assertThat(cursor.checkpoint()).isEqualTo(checkpoint);
            assertThat(cursor.leaseOwner()).isNull();
            assertThat(cursor.nextRunAt()).isAfter(now());
        });
    }

    // Xanh sẵn; đỏ khi breaker không đóng lại hoặc chờ quá lâu. Sàn sống lại thì connector tự phát hiện, không cần
    // restart, và mọi Shop kéo được đơn trong RECOVERY_DEADLINE (N4: không mất đơn quá 15 phút).
    @Test
    void N4_requestsResumeSoonAfterTheMarketplaceRecovers() {
        Instant checkpoint = micros(now().minus(Duration.ofMinutes(3)));
        List<ShopRow> shops = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            ShopRow shop = connectForOrders(checkpoint);
            shopee.seedOrders(shopeeId(shop), 1, checkpoint.minusSeconds(60), now().minusSeconds(10));
            shops.add(shop);
        }
        shopee.failAll(ORDER, 500, "error_server");
        runUntilIdle(Duration.ofSeconds(20));

        shopee.recover(ORDER);
        // Như thể backoff của từng việc đã hết: chỉ đo phần của lớp chịu lỗi.
        await().atMost(RECOVERY_DEADLINE).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            shops.stream().filter(s -> db.cursor(s.shopId()).checkpoint().equals(checkpoint))
                    .forEach(s -> db.makeDue(s.shopId()));
            runUntilIdle(JOB_BUDGET.plus(SLACK));
            assertThat(shops).allSatisfy(s -> assertThat(db.cursor(s.shopId()).checkpoint()).isAfter(checkpoint));
        });
    }

    // Xanh sẵn; đỏ khi lỗi riêng của một Shop làm cả sàn bị coi là hỏng. Token của Shop X bị thu hồi (403
    // invalid_acceess_token, mọi lần). Đó là lỗi của X, không phải dấu hiệu sàn sập: Shop Y vẫn phải gọi được sàn.
    @Test
    void N7_errorsOfOneShopDoNotStopCallsForOtherShops() {
        Instant checkpoint = micros(now().minus(Duration.ofMinutes(3)));
        ShopRow broken = connectForOrders(checkpoint);
        shopee.failShop(shopeeId(broken), 403, "invalid_acceess_token");
        for (int i = 0; i < 12; i++) {
            db.makeDue(broken.shopId());
            assertThat(runOnce(JOB_BUDGET.plus(SLACK))).isEqualTo(1);
        }

        ShopRow healthy = connectForOrders(checkpoint);
        shopee.seedOrders(shopeeId(healthy), 2, checkpoint.minusSeconds(60), now().minusSeconds(10));
        assertThat(runOnce(JOB_BUDGET.plus(SLACK))).isEqualTo(1);

        assertThat(shopee.requests(ORDER, shopeeId(healthy))).isNotEmpty();
        assertThat(db.cursor(healthy.shopId()).checkpoint()).isAfter(checkpoint);
        assertThat(topic.forShop(healthy.shopId())).hasSize(2);
    }

    // Breaker của API đơn đang mở (sàn trả 500 cho get_order_*). API ủy quyền vẫn khỏe: refresh phải đi qua. Một breaker
    // chung cho cả Shopee sẽ chặn luôn refresh, và Shop mất token vì lỗi của một API khác.
    @Test
    void N7_openOrderBreakerDoesNotBlockTokenRefresh() {
        Instant checkpoint = micros(now().minus(Duration.ofMinutes(3)));
        for (int i = 0; i < 10; i++) {
            connectForOrders(checkpoint);
        }
        shopee.failAll(ORDER, 500, "error_server");
        runUntilIdle(Duration.ofSeconds(20));
        int ordersBefore = shopee.requests(ORDER).size();

        ShopRow tokenShop = connectForTokens(Duration.ofMinutes(10));
        long version = stored(tokenShop).tokenVersion();
        assertThat(runOnce(JOB_BUDGET.plus(SLACK))).isEqualTo(1);

        assertThat(stored(tokenShop).tokenVersion()).as("token đã được làm mới").isEqualTo(version + 1);
        assertThat(shopee.requests(ORDER)).as("breaker của API đơn vẫn mở").hasSize(ordersBefore);
    }

    // ---- Retry budget ----

    // Sàn lỗi một phần: 1/3 request trả error_server, dưới ngưỡng mở breaker (50%), nên chỉ retry budget giữ được tải.
    // Thử lại theo từng lời gọi mà không giới hạn tổng thì mọi lỗi đều sinh thêm request, tải lên sàn tăng thêm khoảng
    // một phần ba đúng lúc sàn yếu, và Shopee hạn chế app retry dồn dập (N8, SIM-16).
    @Test
    void N8_partialOutageDoesNotMultiplyRequests() {
        Instant checkpoint = micros(now().minus(Duration.ofMinutes(3)));
        for (int i = 0; i < 60; i++) {
            ShopRow shop = connectForOrders(checkpoint);
            shopee.seedOrders(shopeeId(shop), 1, checkpoint.minusSeconds(60), now().minusSeconds(10));
        }
        shopee.failEvery(ORDER, 3, 500, "error_server");

        runUntilIdle(Duration.ofSeconds(30));

        long distinct = shopee.distinctRequests(ORDER);
        assertThat(shopee.requests(ORDER).size())
                .as("request gửi đi so với %d lời gọi khác nhau", distinct)
                .isLessThanOrEqualTo((int) Math.ceil(distinct * (1 + RETRY_RATIO)) + RETRY_ALLOWANCE);
    }

    // ---- Bulkhead, cô lập ----

    // Tối thứ Sáu, API đơn của Shopee treo. 30 Shop có việc ORDER tới hạn từ trước, 1 Shop có access token còn 10 phút
    // và việc TOKEN vừa tới hạn. Instance chạy vòng nhận việc như SyncScheduler, 3 việc mỗi vòng. Token phải được làm
    // mới kịp: hết hạn là Shop ngừng nhận đơn, và vấn đề của API đơn lan sang Shop đang khỏe.
    @Test
    void N7_hangingOrderApiDoesNotDelayTokenRefresh() throws InterruptedException {
        Instant checkpoint = micros(now().minus(Duration.ofMinutes(3)));
        for (int i = 0; i < 30; i++) {
            ShopRow shop = connectForOrders(checkpoint);
            // Tới hạn trước việc TOKEN: claim_due_syncs nhận việc chờ lâu nhất trước.
            db.setNextRunAt(shop.shopId(), "now() - interval '10 minutes'");
        }
        ShopRow tokenShop = connectForTokens(Duration.ofMinutes(10));
        long version = stored(tokenShop).tokenVersion();
        shopee.hang(ORDER);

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
            await().atMost(TOKEN_DEADLINE).pollInterval(Duration.ofMillis(200))
                    .untilAsserted(() -> assertThat(stored(tokenShop).tokenVersion())
                            .as("token đã được làm mới").isGreaterThan(version));
            assertThat(db.shopStatus(tokenShop.shopId())).isEqualTo(new ShopStatus("Active", null));
        } finally {
            running.set(false);
            shopee.reset();
            scheduler.join(Duration.ofSeconds(30));
        }
    }
}
