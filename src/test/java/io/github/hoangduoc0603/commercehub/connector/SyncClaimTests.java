package io.github.hoangduoc0603.commercehub.connector;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import io.github.hoangduoc0603.commercehub.connector.application.port.out.SyncQueue.ClaimedSync;
import org.junit.jupiter.api.Test;

// Case 2: nhận việc (ADR-0015). Seam: SyncQueue.claimDue, mỗi instanceId đóng vai một instance connector.
class SyncClaimTests extends SyncTestSupport {

    // 60 việc tới hạn của 60 Shop thuộc 3 Workspace. Bốn instance cùng nhận liên tục, mỗi lần tối đa 5, tới khi hết.
    // Không việc nào bị hai instance nhận, không việc nào bị bỏ sót, và lease ghi đúng instance đã nhận.
    @Test
    void F2_4a_concurrentInstancesNeverClaimTheSameSync() throws Exception {
        List<UUID> workspaces = List.of(newWorkspace(), newWorkspace(), newWorkspace());
        Set<UUID> shops = new HashSet<>();
        for (int i = 0; i < 60; i++) {
            shops.add(db.connectShop(workspaces.get(i % 3), channelShopId(), now().minusSeconds(3600)).shopId());
        }

        int instances = 4;
        CyclicBarrier start = new CyclicBarrier(instances);
        List<Future<List<ClaimedSync>>> results = new ArrayList<>();
        try (ExecutorService pool = Executors.newFixedThreadPool(instances)) {
            for (int i = 0; i < instances; i++) {
                String instance = "instance-" + i;
                results.add(pool.submit(() -> {
                    start.await();
                    List<ClaimedSync> mine = new ArrayList<>();
                    List<ClaimedSync> batch;
                    while (!(batch = queue.claimDue(instance, 5)).isEmpty()) {
                        mine.addAll(batch);
                    }
                    return mine;
                }));
            }
        }

        List<UUID> claimed = new ArrayList<>();
        for (int i = 0; i < instances; i++) {
            for (ClaimedSync sync : results.get(i).get()) {
                claimed.add(sync.shopId());
                assertThat(sync.kind()).isEqualTo("ORDER");
                assertThat(db.cursor(sync.shopId()).leaseOwner())
                        .as("lease_owner của Shop %s", sync.shopId())
                        .isEqualTo("instance-" + i);
            }
        }
        assertThat(claimed).as("mỗi việc được nhận đúng một lần").doesNotHaveDuplicates();
        assertThat(new HashSet<>(claimed)).isEqualTo(shops);
    }

    // Case 7 (N7): việc TOKEN vừa tới hạn được nhận trước các việc ORDER đã chờ lâu hơn. API đơn hỏng làm việc ORDER
    // chất đống với next_run_at cũ; xếp theo next_run_at thuần thì việc TOKEN chờ sau tất cả, và token hết hạn.
    @Test
    void N7_tokenSyncIsClaimedBeforeOlderOrderSyncs() {
        UUID workspace = newWorkspace();
        for (int i = 0; i < 5; i++) {
            var shop = db.connectShop(workspace, channelShopId(), now().minusSeconds(3600));
            db.setNextRunAt(shop.shopId(), "now() - interval '1 hour'");
        }
        var tokenShop = db.shopOnly(workspace, channelShopId());
        db.addDueTokenCursor(tokenShop);

        List<ClaimedSync> claimed = queue.claimDue(A, 1);

        assertThat(claimed).singleElement().satisfies(sync -> {
            assertThat(sync.kind()).isEqualTo("TOKEN");
            assertThat(sync.shopId()).isEqualTo(tokenShop.shopId());
        });
    }

    @Test
    void claimReturnsAtMostTheRequestedNumber() {
        UUID workspace = newWorkspace();
        for (int i = 0; i < 5; i++) {
            db.connectShop(workspace, channelShopId(), now().minusSeconds(3600));
        }

        assertThat(queue.claimDue(A, 2)).hasSize(2);
        assertThat(queue.claimDue(B, 10)).hasSize(3);
    }

    @Test
    void F5_2b_syncNotDueYetIsNotClaimed() {
        var shop = db.connectShop(newWorkspace(), channelShopId(), now().minusSeconds(3600));
        db.setNextRunAt(shop.shopId(), "now() + interval '1 minute'");

        assertThat(queue.claimDue(A, 10)).isEmpty();
    }

    // ADR-0015: chỉ Shop Active được nhận việc.
    @Test
    void F2_2a_syncOfDisconnectedShopIsNotClaimed() {
        db.disconnectedShop(newWorkspace(), channelShopId(), now().minusSeconds(3600));

        assertThat(queue.claimDue(A, 10)).isEmpty();
    }

    // Lease còn hạn: instance khác không nhận được, dù dòng vẫn tới hạn theo next_run_at.
    @Test
    void syncWithLiveLeaseIsNotClaimedByAnotherInstance() {
        var shop = db.connectShop(newWorkspace(), channelShopId(), now().minusSeconds(3600));
        assertThat(queue.claimDue(A, 10)).extracting(ClaimedSync::shopId).containsExactly(shop.shopId());

        assertThat(queue.claimDue(B, 10)).isEmpty();
        assertThat(queue.claimDue(A, 10)).as("cả chính instance đang giữ cũng không nhận lại").isEmpty();
    }

    // Instance A nhận việc rồi chết (không bao giờ nhả). Hết lease thì instance B nhận được.
    @Test
    void syncWithExpiredLeaseIsClaimedByAnotherInstance() {
        var shop = db.connectShop(newWorkspace(), channelShopId(), now().minusSeconds(3600));
        assertThat(queue.claimDue(A, 10)).hasSize(1);

        List<ClaimedSync> byB = await()
                .atMost(LEASE_TTL.plus(Duration.ofSeconds(5)))
                .pollInterval(Duration.ofMillis(250))
                .until(() -> queue.claimDue(B, 10), claimed -> !claimed.isEmpty());

        assertThat(byB).extracting(ClaimedSync::shopId).containsExactly(shop.shopId());
        assertThat(db.cursor(shop.shopId()).leaseOwner()).isEqualTo(B);
    }

    // ADR-0015: hàm nhận việc commit ngay. Sau khi claimDue trả về, không còn khóa dòng nào và không còn transaction
    // nào của app đang mở; lease là thứ giữ việc, không phải khóa.
    @Test
    void claimCommitsAtOnceAndLeavesNoRowLock() {
        var shop = db.connectShop(newWorkspace(), channelShopId(), now().minusSeconds(3600));

        assertThat(queue.claimDue(A, 10)).hasSize(1);

        assertThat(db.cursorRowLocked(shop.shopId())).isFalse();
        assertThat(db.appIdleInTransaction()).isZero();
    }
}
