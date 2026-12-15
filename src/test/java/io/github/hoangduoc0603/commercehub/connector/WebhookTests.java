package io.github.hoangduoc0603.commercehub.connector;

import static io.github.hoangduoc0603.commercehub.connector.ConnectorDb.micros;
import static io.github.hoangduoc0603.commercehub.connector.FakeShopeeServer.Group.ORDER;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import io.github.hoangduoc0603.commercehub.connector.ConnectorDb.InboxRow;
import io.github.hoangduoc0603.commercehub.connector.ConnectorDb.ShopRow;
import io.github.hoangduoc0603.commercehub.connector.OrderTopicReader.Published;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

// Case 6 (docs/cases/06-webhook.md): webhook trùng, mất, sai thứ tự. Seam công khai:
//   - endpoint POST /webhooks/shopee qua HTTP thật (như Shopee gửi);
//   - WebhookWorker.processDueOnce (như WebhookScheduler), SyncWorker.runDueOnce (việc ORDER, cũng là đối soát);
//   - topic channel.orders và bộ đếm request của sàn giả (FakeShopeeServer).
// Bảng webhook_inbox chỉ được đọc để kiểm "đã ghi bền" (BR-30), không dựng dữ liệu vào đó.
class WebhookTests extends ShopeeTestSupport {

    // Shopee coi push thất bại nếu không có 2xx trong 3 s; N1 đặt p99 < 300 ms. Một request ở đây phải xong rất xa 3 s
    // kể cả khi API đơn của sàn treo.
    static final Duration ACK_LIMIT = Duration.ofSeconds(1);
    static final Duration RUN_LIMIT = Duration.ofSeconds(6);

    @Autowired
    MeterRegistry meters;

    ShopeePusher pusher;

    @BeforeEach
    void pusher() {
        pusher = new ShopeePusher(port);
    }

    // ---- Ghi bền và trả lời (BR-30) ----

    // Endpoint chỉ kiểm chữ ký, ghi bền, trả 200 với body rỗng (Shopee đòi body rỗng). Không gọi sàn trong request.
    @Test
    void BR30_validPushIsStoredAndAcknowledgedWithAnEmptyBody() {
        ShopRow shop = connected();
        Instant updated = seconds(now().minusSeconds(30));
        shopee.putOrder(shopeeId(shop), FakeShopeeServer.order("SN-1", "READY_TO_SHIP", updated));

        ShopeePusher.Response response = pusher.orderStatus(shopeeId(shop), "SN-1", "READY_TO_SHIP", updated);

        assertThat(response.status()).isEqualTo(200);
        assertThat(response.body()).as("Shopee chỉ tính thành công khi body rỗng").isEmpty();
        assertThat(db.inbox(shop.shopId())).singleElement().satisfies(row -> {
            assertThat(row.channelOrderId()).isEqualTo("SN-1");
            assertThat(row.status()).isEqualTo("Pending");
        });
        assertThat(shopee.requests(ORDER)).as("không gọi sàn trong request webhook").isEmpty();
    }

    // Ai cũng gọi được endpoint công khai. Sai chữ ký thì 401 và không ghi gì: kẻ giả mạo không làm connector gọi sàn
    // thay nó, cũng không lấp đầy inbox.
    @Test
    void BR30_pushWithAWrongSignatureIsRejectedAndNothingIsStored() {
        ShopRow shop = connected();
        long shopId = shopeeId(shop);
        String body = ShopeePusher.orderStatusBody(shopId, "SN-1", "READY_TO_SHIP", now(), now());
        String good = ShopeePusher.sign(ShopeePusher.CALLBACK_URL, body, FakeShopeeServer.PARTNER_KEY);

        List<String> wrongSignatures = new ArrayList<>();
        // Ký bằng khóa khác.
        wrongSignatures.add(ShopeePusher.sign(ShopeePusher.CALLBACK_URL, body, "another-partner-key"));
        // Ký trên URL mà service thấy (localhost) thay vì callback URL đã khai: Shopee không bao giờ ký như vậy.
        wrongSignatures.add(ShopeePusher.sign("http://localhost:" + port + ShopeePusher.PATH, body,
                FakeShopeeServer.PARTNER_KEY));
        // Chữ ký đúng độ dài nhưng sai một ký tự cuối.
        wrongSignatures.add(good.substring(0, good.length() - 1) + (good.endsWith("0") ? "1" : "0"));
        wrongSignatures.add("not-hex");

        for (String signature : wrongSignatures) {
            assertThat(pusher.send(body, signature).status()).as("chữ ký %s", signature).isEqualTo(401);
        }
        assertThat(pusher.send(body, null).status()).as("thiếu header Authorization").isEqualTo(401);
        // Sửa body sau khi ký (đổi trạng thái).
        assertThat(pusher.send(body.replace("READY_TO_SHIP", "CANCELLED"), good).status()).isEqualTo(401);

        assertThat(db.inboxSize()).isZero();
        assertThat(pusher.send(body, good.toUpperCase()).status()).as("hex hoa vẫn là chữ ký đúng").isEqualTo(200);
    }

    // Tối flash sale, API đơn của sàn treo. Endpoint không được chờ sàn: quá 3 s là Shopee tính thất bại, gửi lại, và
    // tỷ lệ thành công dưới 30% thì Shopee tắt subscription, push bị lỡ mất hẳn.
    @Test
    void N1_acknowledgementDoesNotWaitForTheMarketplace() {
        ShopRow shop = connected();
        shopee.hang(ORDER);

        ShopeePusher.Response response = pusher.orderStatus(shopeeId(shop), "SN-1", "READY_TO_SHIP", seconds(now()));

        assertThat(response.status()).isEqualTo(200);
        assertThat(response.took()).isLessThan(ACK_LIMIT);
        assertThat(db.inbox(shop.shopId())).hasSize(1);
    }

    // Push đúng chữ ký nhưng cho Shop không kết nối (vừa ngắt, hoặc chưa kịp kết nối xong). Gửi lại cũng không khác:
    // trả 200 để không kéo tỷ lệ thành công xuống, và không ghi gì.
    @Test
    void F5_2a_pushForAnUnknownShopIsAcknowledgedAndDropped() {
        ShopeePusher.Response response = pusher.orderStatus(987_654_321L, "SN-1", "READY_TO_SHIP", seconds(now()));

        assertThat(response.status()).isEqualTo(200);
        assertThat(db.inboxSize()).isZero();
    }

    // ---- Webhook chỉ là tín hiệu (BR-31) ----

    // Trạng thái trong push không phải nguồn sự thật: connector lấy chi tiết mới nhất từ API rồi mới gửi
    // ChannelOrderSynced. Ở đây sàn đã đi tiếp sang PROCESSED trước khi push READY_TO_SHIP được xử lý.
    @Test
    void F5_2a_pushedOrderIsFetchedFromTheApiAndPublished() {
        ShopRow shop = connected();
        Instant pushed = seconds(now().minusSeconds(60));
        Instant latest = seconds(now().minusSeconds(10));
        shopee.putOrder(shopeeId(shop), FakeShopeeServer.order("SN-1", "PROCESSED", latest));
        pusher.orderStatus(shopeeId(shop), "SN-1", "READY_TO_SHIP", pushed);

        assertThat(processWebhooks(RUN_LIMIT)).isEqualTo(1);

        assertThat(topic.forShop(shop.shopId())).singleElement().satisfies(event -> {
            assertThat(event.channelOrderId()).isEqualTo("SN-1");
            assertThat(event.syncSource()).isEqualTo("Webhook");
            assertThat(event.channelStatus()).as("trạng thái từ API, không từ push").isEqualTo("PROCESSED");
            assertThat(event.status()).isEqualTo("ReadyToShip");
            assertThat(event.channelUpdateTime()).isEqualTo(latest);
        });
        assertThat(db.inbox(shop.shopId())).extracting(InboxRow::status).containsExactly("Done");
    }

    // AC của F5.2a: sàn gửi ToProcess rồi PendingPayment của cùng một đơn (đảo thứ tự, push cũ tới sau). Order phải
    // kết thúc ở ToProcess: không event nào mang trạng thái cũ.
    @Test
    void BR31_pushesInReverseOrderEndWithTheLatestStatus() {
        ShopRow shop = connected();
        Instant paidAt = seconds(now().minusSeconds(120));
        Instant readyAt = seconds(now().minusSeconds(60));
        shopee.putOrder(shopeeId(shop), FakeShopeeServer.order("SN-1", "READY_TO_SHIP", readyAt));

        pusher.orderStatus(shopeeId(shop), "SN-1", "READY_TO_SHIP", readyAt);
        processWebhooks(RUN_LIMIT);
        pusher.orderStatus(shopeeId(shop), "SN-1", "UNPAID", paidAt);
        processWebhooks(RUN_LIMIT);

        assertThat(topic.forShop(shop.shopId())).isNotEmpty().allSatisfy(event -> {
            assertThat(event.status()).isEqualTo("ToProcess");
            assertThat(event.channelUpdateTime()).isEqualTo(readyAt);
        });
    }

    // ---- Trùng (BR-20) ----

    // Shopee gửi lại cùng một thay đổi khi không nhận 2xx kịp (và tài liệu ghi "Can Repeated Same Message: Yes"). Lần
    // gửi lại có field timestamp khác (AS-14). 5 lần nhận chỉ được tốn một lần gọi sàn và một event.
    @Test
    void BR20_duplicatePushesCostOneFetchAndOneEvent() {
        ShopRow shop = connected();
        Instant updated = seconds(now().minusSeconds(30));
        shopee.putOrder(shopeeId(shop), FakeShopeeServer.order("SN-1", "READY_TO_SHIP", updated));
        for (int i = 0; i < 5; i++) {
            String body = ShopeePusher.orderStatusBody(shopeeId(shop), "SN-1", "READY_TO_SHIP", updated,
                    now().plusSeconds(i * 300L));
            String signature = ShopeePusher.sign(ShopeePusher.CALLBACK_URL, body, FakeShopeeServer.PARTNER_KEY);
            assertThat(pusher.send(body, signature).status()).isEqualTo(200);
        }

        processWebhooks(RUN_LIMIT);

        assertThat(db.inbox(shop.shopId())).hasSize(1);
        assertThat(shopee.requests(FakeShopeeServer.DETAIL_PATH)).hasSize(1);
        assertThat(topic.forShop(shop.shopId())).hasSize(1);
    }

    // Đơn đổi trạng thái 3 lần trong vài giây (thanh toán, sẵn sàng giao, đã xử lý): 3 push khác nhau. Xử lý cùng một
    // lô thì chỉ cần hỏi sàn một lần: kết quả là trạng thái mới nhất, và cả 3 dòng đều xong.
    @Test
    void F5_2a_pushesForOneOrderInOneBatchCostOneFetch() {
        ShopRow shop = connected();
        Instant t0 = seconds(now().minusSeconds(30));
        shopee.putOrder(shopeeId(shop), FakeShopeeServer.order("SN-1", "PROCESSED", t0.plusSeconds(2)));
        pusher.orderStatus(shopeeId(shop), "SN-1", "UNPAID", t0);
        pusher.orderStatus(shopeeId(shop), "SN-1", "READY_TO_SHIP", t0.plusSeconds(1));
        pusher.orderStatus(shopeeId(shop), "SN-1", "PROCESSED", t0.plusSeconds(2));

        assertThat(processWebhooks(RUN_LIMIT)).isEqualTo(3);

        assertThat(shopee.requests(FakeShopeeServer.DETAIL_PATH)).hasSize(1);
        assertThat(topic.forShop(shop.shopId())).singleElement()
                .extracting(Published::status).isEqualTo("ReadyToShip");
        assertThat(db.inbox(shop.shopId())).extracting(InboxRow::status).containsOnly("Done");
    }

    // Hai instance xử lý inbox cùng lúc (3 replica trên lab). Không push nào được xử lý hai lần.
    @Test
    void F5_2a_twoInstancesDoNotProcessTheSamePush() throws Exception {
        List<ShopRow> shops = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            ShopRow shop = connected();
            Instant updated = seconds(now().minusSeconds(30));
            shopee.putOrder(shopeeId(shop), FakeShopeeServer.order("SN-" + i, "READY_TO_SHIP", updated));
            pusher.orderStatus(shopeeId(shop), "SN-" + i, "READY_TO_SHIP", updated);
            shops.add(shop);
        }
        // Mỗi lời gọi sàn chậm một chút để hai instance chắc chắn chạy chồng lên nhau.
        shopee.delay(ORDER, Duration.ofMillis(200));

        FutureTask<Integer> a = start(() -> webhookWorker.processDueOnce("instance-a"));
        FutureTask<Integer> b = start(() -> webhookWorker.processDueOnce("instance-b"));
        int claimed = a.get(10, TimeUnit.SECONDS) + b.get(10, TimeUnit.SECONDS);

        assertThat(claimed).isEqualTo(20);
        assertThat(shopee.requests(FakeShopeeServer.DETAIL_PATH)).hasSize(20);
        assertThat(shops).allSatisfy(shop -> {
            assertThat(topic.forShop(shop.shopId())).as("mỗi Shop đúng một event").hasSize(1);
            assertThat(db.inbox(shop.shopId())).extracting(InboxRow::status).containsExactly("Done");
        });
    }

    // ---- Lỗi khi lấy chi tiết ----

    // Đã trả 200 cho sàn thì sàn không gửi lại nữa: push đã nhận không được mất vì sàn lỗi lúc lấy chi tiết. Dòng
    // giữ Pending, lùi lịch, và lần sau gửi được.
    @Test
    void F5_2a_fetchThatFailsIsRetriedLaterNotLost() {
        ShopRow shop = connected();
        Instant updated = seconds(now().minusSeconds(30));
        shopee.putOrder(shopeeId(shop), FakeShopeeServer.order("SN-1", "READY_TO_SHIP", updated));
        pusher.orderStatus(shopeeId(shop), "SN-1", "READY_TO_SHIP", updated);
        shopee.failAll(ORDER, 500, "error_server");

        processWebhooks(RUN_LIMIT);

        assertThat(topic.forShop(shop.shopId())).isEmpty();
        assertThat(db.inbox(shop.shopId())).singleElement().satisfies(row -> {
            assertThat(row.status()).isEqualTo("Pending");
            assertThat(row.attempts()).isEqualTo(1);
            assertThat(row.leaseOwner()).as("lease được trả ngay, không đợi hết hạn").isNull();
            assertThat(row.nextAttemptAt()).as("lùi lịch theo backoff").isAfter(now());
        });
        assertThat(processWebhooks(RUN_LIMIT)).as("chưa tới hạn thì không nhận lại").isZero();

        shopee.recover(ORDER);
        resilience.reset();
        db.makeInboxDue(shop.shopId());
        processWebhooks(RUN_LIMIT);

        assertThat(topic.forShop(shop.shopId())).hasSize(1);
        assertThat(db.inbox(shop.shopId())).extracting(InboxRow::status).containsExactly("Done");
    }

    // ---- Mất (F5.2b, N4) ----

    // Shopee làm mất 2 trong 3 push (hoặc subscription bị tắt). Việc ORDER định kỳ (case 2) là đối soát: nó kéo cả 3
    // đơn, và đếm 2 đơn mà webhook không báo vào connector.reconciliation.found.missing. Chạy lại lần poll sau (cửa sổ
    // chồng lấn 10 phút, nên thấy lại cả 3 đơn) không được đếm lại.
    @Test
    void N4_reconciliationPublishesLostPushesAndCountsThemOnce() {
        Instant checkpoint = micros(now().minus(Duration.ofMinutes(3)));
        ShopRow shop = connectForOrders(checkpoint);
        long shopId = shopeeId(shop);
        Instant t1 = seconds(now().minusSeconds(150));
        Instant t2 = seconds(now().minusSeconds(120));
        Instant t3 = seconds(now().minusSeconds(90));
        shopee.putOrder(shopId, FakeShopeeServer.order("SN-1", "READY_TO_SHIP", t1));
        shopee.putOrder(shopId, FakeShopeeServer.order("SN-2", "READY_TO_SHIP", t2));
        shopee.putOrder(shopId, FakeShopeeServer.order("SN-3", "READY_TO_SHIP", t3));
        pusher.orderStatus(shopId, "SN-1", "READY_TO_SHIP", t1);
        processWebhooks(RUN_LIMIT);
        double before = missingCount();

        assertThat(runOnce(RUN_LIMIT)).isEqualTo(1);

        assertThat(topic.forShop(shop.shopId())).extracting(Published::channelOrderId)
                .contains("SN-1", "SN-2", "SN-3");
        assertThat(missingCount() - before).isEqualTo(2);

        db.makeDue(shop.shopId());
        assertThat(runOnce(RUN_LIMIT)).isEqualTo(1);
        assertThat(missingCount() - before).as("lần poll chồng lấn không đếm lại").isEqualTo(2);
    }

    // ---- Dọn inbox ----

    // Inbox không được lớn mãi. Dòng đã xong quá hạn giữ (7 ngày) bị xóa; dòng còn Pending thì không bao giờ.
    @Test
    void F5_2a_oldProcessedPushesArePurgedButPendingOnesAreKept() {
        ShopRow shop = connected();
        Instant updated = seconds(now().minusSeconds(30));
        shopee.putOrder(shopeeId(shop), FakeShopeeServer.order("SN-1", "READY_TO_SHIP", updated));
        pusher.orderStatus(shopeeId(shop), "SN-1", "READY_TO_SHIP", updated);
        processWebhooks(RUN_LIMIT);
        pusher.orderStatus(shopeeId(shop), "SN-2", "READY_TO_SHIP", updated);
        db.ageInbox(shop.shopId(), "8 days");

        assertThat(webhookWorker.purgeOld()).isEqualTo(1);

        assertThat(db.inbox(shop.shopId())).singleElement().satisfies(row -> {
            assertThat(row.channelOrderId()).isEqualTo("SN-2");
            assertThat(row.status()).isEqualTo("Pending");
        });
    }

    // Shop Shopee đã kết nối, việc ORDER chưa tới hạn (test webhook không muốn poll chen vào).
    private ShopRow connected() {
        ShopRow shop = connectForOrders(micros(now()));
        db.setNextRunAt(shop.shopId(), "now() + interval '1 hour'");
        return shop;
    }

    private double missingCount() {
        Counter counter = meters.find("connector.reconciliation.found.missing").tag("marketplace", "SHOPEE").counter();
        return counter == null ? 0 : counter.count();
    }

    private static Instant seconds(Instant instant) {
        return instant.truncatedTo(ChronoUnit.SECONDS);
    }

    private static <T> FutureTask<T> start(Callable<T> work) {
        FutureTask<T> task = new FutureTask<>(work);
        Thread.ofVirtual().start(task);
        return task;
    }
}
