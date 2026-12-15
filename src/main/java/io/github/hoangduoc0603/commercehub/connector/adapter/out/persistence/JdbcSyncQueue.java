package io.github.hoangduoc0603.commercehub.connector.adapter.out.persistence;

import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import io.github.hoangduoc0603.commercehub.connector.application.SyncProperties;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.SyncQueue;
import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

// Lease có hiệu lực nhờ hai phía cùng kiểm nó bằng MỘT đồng hồ, đồng hồ của PostgreSQL: claim_due_syncs chỉ nhận dòng
// có lease đã hết hạn, còn complete và retryLater chỉ ghi khi lease còn hạn và còn là của mình.
@Repository
class JdbcSyncQueue implements SyncQueue {

    private final JdbcClient jdbc;
    private final SyncProperties properties;

    JdbcSyncQueue(JdbcClient jdbc, SyncProperties properties) {
        this.jdbc = jdbc;
        this.properties = properties;
    }

    // Không @Transactional: một câu lệnh, autocommit, nên lease được commit ngay và khóa dòng nhả ngay. Không cần
    // khai Workspace: hàm là SECURITY DEFINER của role BYPASSRLS.
    @Override
    public List<ClaimedSync> claimDue(String instanceId, int max) {
        return jdbc.sql("""
                        select workspace_id, shop_id, kind
                        from claim_due_syncs(:owner, make_interval(secs => :ttlSeconds), :max)""")
                .param("owner", instanceId)
                .param("ttlSeconds", seconds(properties.leaseTtl()))
                .param("max", max)
                .query(ClaimedSync.class)
                .list();
    }

    // @Transactional vì RLS: WorkspaceTransactionListener đặt app.workspace_id ở đầu transaction. Chạy autocommit thì
    // RLS lọc hết và câu UPDATE khớp 0 dòng, trông giống hệt mất lease.
    // Kiểm lease và ghi nằm trong cùng một câu UPDATE. Đọc lease trước rồi mới ghi thì lease có thể hết hạn ở giữa.
    @Override
    @Transactional
    public boolean complete(ClaimedSync sync, String instanceId, @Nullable Instant checkpoint, Duration nextRunIn) {
        return jdbc.sql("""
                        update sync_cursor
                        set checkpoint = coalesce(:checkpoint, checkpoint),
                            next_run_at = now() + make_interval(secs => :nextRunInSeconds),
                            consecutive_failures = 0,
                            lease_owner = null,
                            lease_until = null
                        where workspace_id = :workspaceId and shop_id = :shopId and kind = :kind
                          and lease_owner = :owner and lease_until > now()""")
                // Kiểu SQL ghi rõ: với null, pgjdbc không đoán được kiểu cho coalesce.
                .param("checkpoint", checkpoint == null ? null : checkpoint.atOffset(ZoneOffset.UTC),
                        Types.TIMESTAMP_WITH_TIMEZONE)
                .param("nextRunInSeconds", seconds(nextRunIn))
                .param("workspaceId", sync.workspaceId())
                .param("shopId", sync.shopId())
                .param("kind", sync.kind())
                .param("owner", instanceId)
                .update() == 1;
    }

    @Override
    @Transactional
    public boolean retryLater(ClaimedSync sync, String instanceId, Duration nextRunIn) {
        return jdbc.sql("""
                        update sync_cursor
                        set next_run_at = now() + make_interval(secs => :nextRunInSeconds),
                            consecutive_failures = consecutive_failures + 1,
                            lease_owner = null,
                            lease_until = null
                        where workspace_id = :workspaceId and shop_id = :shopId and kind = :kind
                          and lease_owner = :owner and lease_until > now()""")
                .param("nextRunInSeconds", seconds(nextRunIn))
                .param("workspaceId", sync.workspaceId())
                .param("shopId", sync.shopId())
                .param("kind", sync.kind())
                .param("owner", instanceId)
                .update() == 1;
    }

    @Override
    @Transactional
    public boolean postpone(ClaimedSync sync, String instanceId, Duration nextRunIn) {
        return jdbc.sql("""
                        update sync_cursor
                        set next_run_at = now() + make_interval(secs => :nextRunInSeconds),
                            lease_owner = null,
                            lease_until = null
                        where workspace_id = :workspaceId and shop_id = :shopId and kind = :kind
                          and lease_owner = :owner and lease_until > now()""")
                .param("nextRunInSeconds", seconds(nextRunIn))
                .param("workspaceId", sync.workspaceId())
                .param("shopId", sync.shopId())
                .param("kind", sync.kind())
                .param("owner", instanceId)
                .update() == 1;
    }

    private static double seconds(Duration duration) {
        return duration.toMillis() / 1000.0;
    }
}
