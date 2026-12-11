package io.github.hoangduoc0603.commercehub.connector.application.port.out;

import java.util.List;
import java.util.UUID;

// Hàng đợi việc trong PostgreSQL (bảng sync_cursor, ADR-0015). Test gọi claimDue trực tiếp để kiểm tranh chấp nhận
// việc. Chủ repo thêm các thao tác khác (ghi tiến độ, nhả việc…) tùy thiết kế.
public interface SyncQueue {

    // Nhận tối đa max việc đã tới hạn cho instanceId. Hai instance gọi cùng lúc không bao giờ nhận cùng một việc.
    List<ClaimedSync> claimDue(String instanceId, int max);

    // Chỉ ID: mọi dữ liệu khác đọc lại trong context Workspace của việc (ADR-0010, ADR-0015).
    record ClaimedSync(UUID workspaceId, UUID shopId, String kind) {
    }
}
