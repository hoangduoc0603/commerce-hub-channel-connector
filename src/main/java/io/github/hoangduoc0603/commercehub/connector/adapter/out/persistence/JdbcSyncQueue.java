package io.github.hoangduoc0603.commercehub.connector.adapter.out.persistence;

import java.util.List;

import io.github.hoangduoc0603.commercehub.connector.application.port.out.SyncQueue;
import org.springframework.stereotype.Repository;

// ◀── PHẦN LÕI case 2, chủ repo viết (cùng thân hàm claim_due_syncs trong migration V202612111210).
@Repository
class JdbcSyncQueue implements SyncQueue {

    @Override
    public List<ClaimedSync> claimDue(String instanceId, int max) {
        throw new UnsupportedOperationException("case 2: not implemented yet");
    }
}
