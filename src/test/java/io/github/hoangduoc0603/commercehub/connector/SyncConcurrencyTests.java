package io.github.hoangduoc0603.commercehub.connector;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import io.github.hoangduoc0603.commercehub.connector.ConnectorDb.ShopRow;
import io.github.hoangduoc0603.commercehub.connector.FakeMarketplace.ListCall;
import io.github.hoangduoc0603.commercehub.connector.OrderTopicReader.Published;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceOrders.ChannelOrder;
import org.junit.jupiter.api.Test;

// Case 2: nhiều việc cùng lúc (ADR-0015, "song song có giới hạn"; nhiều instance chia việc).
class SyncConcurrencyTests extends SyncTestSupport {

    // 7 Shop tới hạn, mỗi lời gọi sàn mất 400 ms. Một instance chạy song song, nhưng không quá max-concurrent (3)
    // việc cùng lúc: một Shop đang kéo bù không được chiếm hết sức của instance.
    @Test
    void F2_4a_oneInstanceRunsAtMostMaxConcurrentSyncsInParallel() {
        List<ShopRow> shops = new ArrayList<>();
        for (int i = 0; i < 7; i++) {
            shops.add(db.connectShop(newWorkspace(), channelShopId(), now().minus(Duration.ofMinutes(30))));
        }
        marketplace.slowDownLists(Duration.ofMillis(400));

        int total = 0;
        for (int round = 0; round < 10 && total < shops.size(); round++) {
            int claimed = worker.runDueOnce(A);
            assertThat(claimed).isLessThanOrEqualTo(MAX_CONCURRENT);
            total += claimed;
        }

        assertThat(total).isEqualTo(shops.size());
        assertThat(marketplace.peakInFlight()).as("số lời gọi sàn cùng lúc").isBetween(2, MAX_CONCURRENT);
        assertThat(shops).allSatisfy(shop ->
                assertThat(db.cursor(shop.shopId()).nextRunAt()).isAfter(now().plus(Duration.ofMinutes(4))));
    }

    // Ba Shop trong cùng một lượt nhận, một Shop lỗi: hai Shop kia vẫn xong.
    @Test
    void F2_4a_oneFailingShopDoesNotStopTheOthersInTheSameBatch() {
        Instant checkpoint = ConnectorDb.micros(now().minus(Duration.ofMinutes(30)));
        ShopRow failing = db.connectShop(newWorkspace(), channelShopId(), checkpoint);
        List<ShopRow> healthy = List.of(
                db.connectShop(newWorkspace(), channelShopId(), checkpoint),
                db.connectShop(newWorkspace(), channelShopId(), checkpoint));
        marketplace.failNextLists(failing.channelShopId(), 1);

        assertThat(worker.runDueOnce(A)).isEqualTo(3);

        assertThat(db.cursor(failing.shopId()).checkpoint()).isEqualTo(checkpoint);
        assertThat(healthy).allSatisfy(shop ->
                assertThat(db.cursor(shop.shopId()).checkpoint()).isAfter(checkpoint));
    }

    // Hai instance cùng chạy vòng lặp trên 12 Shop đang kéo bù 2 ngày. Không lúc nào hai instance cùng làm một Shop,
    // mọi Shop đuổi kịp, mọi đơn lên topic, cửa sổ của mỗi Shop nối nhau không hở.
    @Test
    void F2_4a_twoInstancesTogetherSyncEveryShopWithoutWorkingOnTheSameShopAtOnce() throws Exception {
        Instant start = now();
        List<ShopRow> shops = new ArrayList<>();
        List<List<ChannelOrder>> seeded = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            ShopRow shop = db.connectShop(newWorkspace(), channelShopId(),
                    ConnectorDb.micros(start.minus(Duration.ofDays(2))));
            shops.add(shop);
            seeded.add(marketplace.seed(shop.channelShopId(), 10,
                    start.minus(Duration.ofDays(2)).plusSeconds(60), start.minusSeconds(60)));
        }
        // Đủ chậm để hai lời gọi của cùng một Shop, nếu có, chồng lên nhau và bị phát hiện.
        marketplace.slowDownLists(Duration.ofMillis(50));

        CyclicBarrier begin = new CyclicBarrier(2);
        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            List<Future<?>> loops = new ArrayList<>();
            for (String instance : List.of(A, B)) {
                loops.add(pool.submit(() -> {
                    begin.await();
                    long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
                    while (!allCaughtUp(shops)) {
                        if (System.nanoTime() > deadline) {
                            throw new AssertionError("Shops did not catch up within 60 s");
                        }
                        if (worker.runDueOnce(instance) == 0) {
                            Thread.sleep(50);
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> loop : loops) {
                loop.get(90, TimeUnit.SECONDS);
            }
        }

        assertThat(marketplace.sameShopOverlaps).as("Shop bị hai instance làm cùng lúc").isEmpty();
        assertThat(marketplace.limitViolations).isEmpty();
        for (int i = 0; i < shops.size(); i++) {
            ShopRow shop = shops.get(i);
            assertThat(topic.forShop(shop.shopId())).extracting(Published::channelOrderId)
                    .containsAll(seeded.get(i).stream().map(ChannelOrder::channelOrderId).toList());
            List<ListCall> windows = marketplace.windows(shop.channelShopId());
            for (int w = 1; w < windows.size(); w++) {
                assertThat(windows.get(w).from()).as("Shop %s, cửa sổ %d hở", shop.channelShopId(), w)
                        .isBeforeOrEqualTo(windows.get(w - 1).to());
            }
        }
    }

    private boolean allCaughtUp(List<ShopRow> shops) {
        Instant soon = now().plusSeconds(60);
        return shops.stream().allMatch(shop -> db.cursor(shop.shopId()).nextRunAt().isAfter(soon));
    }
}
