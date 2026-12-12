package io.github.hoangduoc0603.commercehub.connector;

import static io.github.hoangduoc0603.commercehub.connector.ConnectorDb.micros;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;

import io.github.hoangduoc0603.commercehub.connector.ConnectorDb.Cursor;
import io.github.hoangduoc0603.commercehub.connector.FakeMarketplace.ListCall;
import io.github.hoangduoc0603.commercehub.connector.OrderTopicReader.Published;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.ChannelOrderSynced;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceOrders.ChannelOrder;
import io.github.hoangduoc0603.commercehub.connector.domain.ChannelIds;
import org.junit.jupiter.api.Test;

// Case 2: việc ORDER với checkpoint at-least-once (ADR-0015, F2.4a, F5.2b). Seam: SyncWorker.runDueOnce → sàn giả →
// topic channel.orders (Kafka thật) và dòng sync_cursor.
class OrderSyncTests extends SyncTestSupport {

    // Shop mới kết nối: checkpoint = now − 30 ngày (luồng kết nối đặt). Kéo bù theo đoạn ≤ 1 ngày (cộng phần chồng
    // lấn), mỗi đoạn xong thì tới hạn lại ngay, tới khi đuổi kịp. Các cửa sổ nối nhau không hở, mọi đơn đều lên topic.
    @Test
    void F2_4a_newShopBackfills30DaysInChunksOfAtMostOneDayWithoutGaps() {
        Instant start = now();
        Instant initial = micros(start.minus(Duration.ofDays(30)));
        var shop = db.connectShop(newWorkspace(), channelShopId(), initial);
        List<ChannelOrder> seeded = marketplace.seed(shop.channelShopId(), 90,
                start.minus(Duration.ofDays(30)).plus(Duration.ofHours(1)), start.minusSeconds(60));

        int runs = 0;
        // Còn tụt lại thì next_run_at ≈ now; đuổi kịp thì next_run_at ≈ now + 5 phút.
        while (db.cursor(shop.shopId()).nextRunAt().isBefore(now().plusSeconds(60))) {
            assertThat(runs++).as("số lần chạy để đuổi kịp 30 ngày").isLessThan(40);
            assertThat(worker.runDueOnce(A)).as("Shop còn tụt lại phải tới hạn lại ngay (lần chạy %d)", runs)
                    .isEqualTo(1);
        }

        List<ListCall> windows = marketplace.windows(shop.channelShopId());
        assertThat(marketplace.limitViolations).isEmpty();
        assertThat(windows).allSatisfy(w -> assertThat(w.length()).isLessThanOrEqualTo(CHUNK.plus(OVERLAP)));
        assertThat(windows.getFirst().from()).isBeforeOrEqualTo(initial);
        for (int i = 1; i < windows.size(); i++) {
            assertThat(windows.get(i).from()).as("cửa sổ %d bắt đầu sau khi cửa sổ trước kết thúc (hở)", i)
                    .isBeforeOrEqualTo(windows.get(i - 1).to());
        }
        assertThat(windows.getLast().to()).isAfterOrEqualTo(start);
        assertThat(db.cursor(shop.shopId()).checkpoint()).isAfterOrEqualTo(micros(start));

        List<Published> published = topic.forShop(shop.shopId());
        assertThat(published).extracting(Published::channelOrderId).containsAll(
                seeded.stream().map(ChannelOrder::channelOrderId).toList());
        assertThat(published)
                .filteredOn(p -> p.channelUpdateTime().isBefore(start.minus(Duration.ofDays(2))))
                .isNotEmpty()
                .allSatisfy(p -> assertThat(p.syncSource()).isEqualTo(ChannelOrderSynced.BACKFILL));
    }

    // F5.2b: cửa sổ kế bắt đầu từ checkpoint − 10 phút (đồng hồ hai bên lệch, sàn ghi update_time trễ). Checkpoint mới
    // là time_to của cửa sổ đã xong, theo đồng hồ connector, không phải update_time lớn nhất đã thấy (ADR-0015).
    @Test
    void F5_2b_windowStartsTenMinutesBeforeCheckpointAndCheckpointBecomesItsEnd() {
        Instant checkpoint = micros(now().minus(Duration.ofMinutes(3)));
        var shop = db.connectShop(newWorkspace(), channelShopId(), checkpoint);
        // Đơn cập nhật lúc checkpoint − 8 phút: chỉ lấy được nhờ phần chồng lấn.
        marketplace.add(shop.channelShopId(), FakeMarketplace.order("late-1", checkpoint.minus(Duration.ofMinutes(8))));
        marketplace.add(shop.channelShopId(), FakeMarketplace.order("new-1", checkpoint.plusSeconds(60)));

        Instant runStart = now();
        assertThat(worker.runDueOnce(A)).isEqualTo(1);
        Instant runEnd = now();

        List<ListCall> windows = marketplace.windows(shop.channelShopId());
        assertThat(windows).hasSize(1);
        ListCall window = windows.getFirst();
        assertThat(window.from()).isEqualTo(checkpoint.minus(OVERLAP));
        assertThat(window.to()).isBetween(runStart.minus(SLACK), runEnd.plus(SLACK));
        assertThat(db.cursor(shop.shopId()).checkpoint()).isCloseTo(window.to(), within(1, ChronoUnit.MILLIS));

        assertThat(topic.forShop(shop.shopId()))
                .extracting(Published::channelOrderId, Published::syncSource)
                .containsExactlyInAnyOrder(
                        org.assertj.core.groups.Tuple.tuple("late-1", ChannelOrderSynced.POLL),
                        org.assertj.core.groups.Tuple.tuple("new-1", ChannelOrderSynced.POLL));
    }

    // F5.2b: đã đuổi kịp thì chạy lại sau 5 phút cộng jitter (rải lịch các Shop, ADR-0015 "Hệ quả").
    @Test
    void F5_2b_caughtUpShopIsPolledAgainAfterPeriodPlusJitter() {
        var shop = db.connectShop(newWorkspace(), channelShopId(), micros(now().minus(Duration.ofMinutes(5))));

        Instant runStart = now();
        assertThat(worker.runDueOnce(A)).isEqualTo(1);
        Instant runEnd = now();

        assertThat(db.cursor(shop.shopId()).nextRunAt())
                .isBetween(runStart.plus(PERIOD).minus(SLACK), runEnd.plus(PERIOD).plus(JITTER).plus(SLACK));
    }

    // Một cửa sổ 130 đơn: 7 trang danh sách, chi tiết theo lô ≤ 50. Mọi trang đều lên topic, key là orderId, JSON không
    // type header (ADR-0019), orderId tính theo ADR-0009.
    @Test
    void F5_2b_everyPageOfTheWindowIsPublishedKeyedByOrderId() {
        var shop = db.connectShop(newWorkspace(), channelShopId(), micros(now().minus(Duration.ofHours(1))));
        List<ChannelOrder> seeded = marketplace.seed(shop.channelShopId(), 130,
                now().minus(Duration.ofMinutes(55)), now().minusSeconds(60));

        assertThat(worker.runDueOnce(A)).isEqualTo(1);

        assertThat(marketplace.limitViolations).isEmpty();
        List<Published> published = topic.forShop(shop.shopId());
        assertThat(published).extracting(Published::channelOrderId).doesNotHaveDuplicates()
                .containsExactlyInAnyOrderElementsOf(seeded.stream().map(ChannelOrder::channelOrderId).toList());
        assertThat(published).allSatisfy(p -> {
            assertThat(p.orderId()).isEqualTo(ChannelIds.orderId(shop.shopId(), p.channelOrderId()));
            assertThat(p.key()).isEqualTo(p.orderId().toString());
            assertThat(p.workspaceId()).isEqualTo(shop.workspaceId());
            assertThat(p.hasTypeHeader()).isFalse();
        });
    }

    // Kafka lỗi sau khi 40 trong 130 đơn của cửa sổ đã được ack (như pod chết giữa cửa sổ). Checkpoint không được dời
    // (ADR-0015: chỉ dời sau khi MỌI trang đã ack), việc lùi lịch theo backoff. Lần chạy sau kéo lại cả cửa sổ: đơn
    // trùng thì vô hại (order áp theo version, case 1), đơn thiếu thì không được có.
    @Test
    void F2_4a_kafkaFailureMidWindowKeepsCheckpointAndRetryPublishesEveryOrder() {
        Instant checkpoint = micros(now().minus(Duration.ofHours(1)));
        var shop = db.connectShop(newWorkspace(), channelShopId(), checkpoint);
        List<ChannelOrder> seeded = marketplace.seed(shop.channelShopId(), 130,
                now().minus(Duration.ofMinutes(55)), now().minusSeconds(60));
        publishFaults.failAfter(40);

        assertThat(worker.runDueOnce(A)).as("việc lỗi vẫn tính là đã nhận; runDueOnce không ném").isEqualTo(1);
        Instant runEnd = now();

        assertThat(publishFaults.failures()).as("lỗi Kafka giả đã xảy ra").isPositive();
        Cursor afterFailure = db.cursor(shop.shopId());
        assertThat(afterFailure.checkpoint()).isEqualTo(checkpoint);
        assertThat(afterFailure.nextRunAt()).as("lùi lịch theo backoff").isAfter(runEnd);

        publishFaults.reset();
        db.makeDue(shop.shopId());
        assertThat(worker.runDueOnce(B)).as("việc lỗi đã được nhả: B nhận ngay khi tới hạn").isEqualTo(1);

        assertThat(topic.forShop(shop.shopId())).extracting(Published::channelOrderId)
                .containsAll(seeded.stream().map(ChannelOrder::channelOrderId).toList());
        assertThat(db.cursor(shop.shopId()).checkpoint()).isAfter(checkpoint);
    }

    // Sàn lỗi tạm thời (503, 429) ba lần liền: mỗi lần checkpoint giữ nguyên và lịch lùi xa hơn (backoff, trần
    // 15 phút). Sàn hồi lại thì chạy bình thường.
    @Test
    void F5_2b_marketplaceOutageBacksOffLongerEachTimeWithoutMovingCheckpoint() {
        Instant checkpoint = micros(now().minus(Duration.ofMinutes(20)));
        var shop = db.connectShop(newWorkspace(), channelShopId(), checkpoint);
        marketplace.seed(shop.channelShopId(), 3, now().minus(Duration.ofMinutes(15)), now().minusSeconds(60));
        marketplace.failNextLists(shop.channelShopId(), 3);

        Duration[] delays = new Duration[3];
        for (int i = 0; i < 3; i++) {
            db.makeDue(shop.shopId());
            assertThat(worker.runDueOnce(i % 2 == 0 ? A : B)).as("lần lỗi %d", i + 1).isEqualTo(1);
            Instant runEnd = now();
            Cursor cursor = db.cursor(shop.shopId());
            assertThat(cursor.checkpoint()).isEqualTo(checkpoint);
            assertThat(cursor.nextRunAt()).isAfter(runEnd).isBefore(runEnd.plus(BACKOFF_MAX).plus(SLACK));
            delays[i] = Duration.between(runEnd, cursor.nextRunAt());
        }
        assertThat(delays[2]).as("lần lỗi thứ ba lùi xa hơn lần đầu").isGreaterThan(delays[0]);
        assertThat(topic.forShop(shop.shopId())).isEmpty();

        db.makeDue(shop.shopId());
        assertThat(worker.runDueOnce(A)).isEqualTo(1);
        assertThat(db.cursor(shop.shopId()).checkpoint()).isAfter(checkpoint);
        assertThat(topic.forShop(shop.shopId())).hasSize(3);
    }

    // Không có đơn nào trong cửa sổ vẫn là xong: checkpoint phải dời. Nếu không, Shop ít đơn có cửa sổ dài mãi ra.
    @Test
    void F5_2b_windowWithoutOrdersStillMovesCheckpoint() {
        Instant checkpoint = micros(now().minus(Duration.ofHours(1)));
        var shop = db.connectShop(newWorkspace(), channelShopId(), checkpoint);

        assertThat(worker.runDueOnce(A)).isEqualTo(1);

        assertThat(db.cursor(shop.shopId()).checkpoint()).isAfter(checkpoint.plus(Duration.ofMinutes(59)));
        assertThat(topic.forShop(shop.shopId())).isEmpty();
    }

    // Số lần lỗi là LIÊN TIẾP: sàn hồi rồi lỗi lại thì backoff bắt đầu lại từ đầu, không tiếp tục từ lần trước.
    @Test
    void F5_2b_backoffStartsOverAfterASuccessfulRun() {
        var shop = db.connectShop(newWorkspace(), channelShopId(), micros(now().minus(Duration.ofMinutes(20))));
        marketplace.failNextLists(shop.channelShopId(), 3);
        for (int i = 0; i < 4; i++) {
            db.makeDue(shop.shopId());
            assertThat(worker.runDueOnce(A)).isEqualTo(1);
        }

        marketplace.failNextLists(shop.channelShopId(), 1);
        db.makeDue(shop.shopId());
        assertThat(worker.runDueOnce(A)).isEqualTo(1);

        assertThat(db.cursor(shop.shopId()).nextRunAt()).isBefore(now().plusSeconds(30).plus(SLACK));
    }
}
