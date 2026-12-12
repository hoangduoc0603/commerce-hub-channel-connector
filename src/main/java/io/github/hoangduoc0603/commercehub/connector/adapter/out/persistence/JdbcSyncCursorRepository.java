package io.github.hoangduoc0603.commercehub.connector.adapter.out.persistence;

import io.github.hoangduoc0603.commercehub.connector.application.port.out.SyncCursorRepository;
import io.github.hoangduoc0603.commercehub.connector.domain.SyncCursor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.UUID;

/**
 * @author duochv on 12/12/26 23:55
 */
@Repository
class JdbcSyncCursorRepository implements SyncCursorRepository {
    private final JdbcClient jdbc;

    JdbcSyncCursorRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    // @Transactional vì RLS (xem JdbcSyncQueue.complete): không có transaction thì luôn trả rỗng.
    @Override
    @Transactional(readOnly = true)
    public Optional<SyncCursor> find(UUID workspaceId, UUID shopId, String kind) {
        return jdbc.sql("""
                        select workspace_id, shop_id, kind, checkpoint, next_run_at, lease_owner, lease_until,
                               consecutive_failures
                        from sync_cursor
                        where workspace_id = :workspaceId and shop_id = :shopId and kind = :kind""")
                .param("workspaceId", workspaceId)
                .param("shopId", shopId)
                .param("kind", kind)
                .query(SyncCursor.class)
                .optional();
    }
}
