package io.github.hoangduoc0603.commercehub.connector;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import io.github.hoangduoc0603.commercehub.connector.ConnectorDb.Cursor;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.SyncQueue.ClaimedSync;
import org.junit.jupiter.api.Test;

// Case 2: lease trong lúc chạy việc (ADR-0015). Seam: SyncWorker.runDueOnce, sàn giả chặn được từng lời gọi.
class SyncLeaseTests extends SyncTestSupport {

    // Instance A nhận việc rồi treo giữa lúc gọi sàn (GC pause, mạng chậm) lâu hơn lease. Instance B nhận lại việc và
    // làm xong. A tỉnh lại và chạy tiếp phần còn lại của nó: A không được ghi đè bất cứ gì B đã ghi vào sync_cursor
    // (checkpoint, lịch chạy, lease). Event A lỡ gửi sau khi mất lease thì vô hại (ADR-0015, "Hệ quả").
    @Test
    void F2_4a_instanceThatLostItsLeaseCannotOverwriteTheSync() throws Exception {
        var shop = db.connectShop(newWorkspace(), channelShopId(), now().minus(Duration.ofHours(1)));
        marketplace.seed(shop.channelShopId(), 5, now().minus(Duration.ofMinutes(50)), now().minusSeconds(60));
        var gate = marketplace.blockNextList(shop.channelShopId());

        Cursor afterB;
        try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
            Future<Integer> slowA = pool.submit(() -> worker.runDueOnce(A));
            gate.awaitEntered();
            Thread.sleep(LEASE_TTL.plusSeconds(1));

            assertThat(worker.runDueOnce(B)).as("B nhận lại việc sau khi lease của A hết hạn").isEqualTo(1);
            afterB = db.cursor(shop.shopId());
            assertThat(afterB.checkpoint()).as("B đã dời checkpoint").isAfter(now().minus(Duration.ofMinutes(1)));

            gate.open();
            try {
                slowA.get(30, TimeUnit.SECONDS);
            } catch (ExecutionException ignored) {
                // A phát hiện mất lease bằng cách nào (exception, log, bỏ qua) là thiết kế của chủ repo.
            }
        }

        assertThat(db.cursor(shop.shopId())).as("dòng sync_cursor giữ nguyên như B để lại").isEqualTo(afterB);
    }

    // Như trên, nhưng A tỉnh lại rồi gặp lỗi. Nhánh lỗi cũng ghi sync_cursor (lùi lịch, nhả lease), nên cũng phải bị
    // chặn: nếu không, A lùi lịch của một việc mà B đã làm xong.
    @Test
    void F2_4a_instanceThatLostItsLeaseAndThenFailsCannotRescheduleTheSync() throws Exception {
        var shop = db.connectShop(newWorkspace(), channelShopId(), now().minus(Duration.ofHours(1)));
        marketplace.seed(shop.channelShopId(), 5, now().minus(Duration.ofMinutes(50)), now().minusSeconds(60));
        var gate = marketplace.blockNextList(shop.channelShopId());

        Cursor afterB;
        try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
            Future<Integer> slowA = pool.submit(() -> worker.runDueOnce(A));
            gate.awaitEntered();
            Thread.sleep(LEASE_TTL.plusSeconds(1));
            assertThat(worker.runDueOnce(B)).isEqualTo(1);
            afterB = db.cursor(shop.shopId());

            publishFaults.failAfter(0);
            gate.open();
            slowA.get(30, TimeUnit.SECONDS);
        }

        assertThat(publishFaults.failures()).as("A đã gặp lỗi Kafka sau khi mất lease").isPositive();
        assertThat(db.cursor(shop.shopId())).isEqualTo(afterB);
    }

    // Việc xong thì nhả: tới hạn lần sau là instance nào cũng nhận được ngay, không phải chờ lease cũ hết hạn.
    @Test
    void F5_2b_finishedSyncCanBeClaimedByAnyInstanceAsSoonAsItIsDue() {
        var shop = db.connectShop(newWorkspace(), channelShopId(), now().minus(Duration.ofHours(1)));
        assertThat(worker.runDueOnce(A)).isEqualTo(1);

        db.makeDue(shop.shopId());

        assertThat(queue.claimDue(B, 10)).extracting(ClaimedSync::shopId).containsExactly(shop.shopId());
    }

    // ADR-0015: không giữ transaction khi gọi sàn. Một lời gọi sàn có thể mất hàng chục giây; transaction mở suốt lúc
    // đó giữ một server connection của PgBouncer (pool 8) và chặn autovacuum dọn sync_cursor.
    @Test
    void F2_4a_noTransactionIsOpenWhileWaitingForTheMarketplace() throws Exception {
        var shop = db.connectShop(newWorkspace(), channelShopId(), now().minus(Duration.ofHours(1)));
        var gate = marketplace.blockNextList(shop.channelShopId());

        try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
            Future<Integer> run = pool.submit(() -> worker.runDueOnce(A));
            gate.awaitEntered();

            assertThat(db.appIdleInTransaction()).as("transaction của app đang mở trong lúc chờ sàn").isZero();
            assertThat(db.cursorRowLocked(shop.shopId())).as("dòng sync_cursor bị khóa trong lúc chờ sàn").isFalse();

            gate.open();
            assertThat(run.get(30, TimeUnit.SECONDS)).isEqualTo(1);
        }
    }
}
