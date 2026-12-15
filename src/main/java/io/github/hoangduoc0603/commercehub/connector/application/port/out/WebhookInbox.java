package io.github.hoangduoc0603.commercehub.connector.application.port.out;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;

// Webhook inbox trong PostgreSQL (bảng webhook_inbox, case 6). Vòng đời một dòng: add (endpoint) → claimDue → (gọi sàn,
// gửi Kafka, không giữ transaction) → markDone hoặc retryLater. Pod chết giữa chừng thì lease tự hết hạn.
public interface WebhookInbox {

    // Trong Workspace hiện tại. false: đã có dòng cho đúng thay đổi này, không ghi gì.
    boolean add(NewEntry entry);

    // Chéo Workspace. Hai instance gọi cùng lúc không bao giờ nhận cùng một dòng.
    List<ClaimedEntry> claimDue(String instanceId, int max);

    // Trong Workspace hiện tại. Chỉ ghi các dòng instanceId còn giữ lease. Trả về số dòng đã ghi.
    int markDone(Collection<UUID> ids, String instanceId);

    // Trong Workspace hiện tại. Tăng attempts, lùi lịch theo backoff, hoặc chuyển Abandoned khi quá max-attempts.
    // Trả về số dòng vừa chuyển Abandoned.
    int retryLater(Collection<UUID> ids, String instanceId);

    // Trong Workspace hiện tại. Shop đang bị giới hạn tốc độ (case 8): hẹn lại sau delay, KHÔNG tăng attempts (bị giới
    // hạn không được đẩy dòng tới Abandoned). Trả về số dòng đã ghi.
    int postpone(Collection<UUID> ids, String instanceId, Duration delay);

    // Trong Workspace hiện tại. update_time mới nhất từng được push cho mỗi đơn trong danh sách; đơn chưa từng có push
    // thì không có trong map.
    Map<String, Instant> latestPushed(UUID shopId, Collection<String> channelOrderIds);

    // Chéo Workspace. Trả về số dòng đã xóa.
    int purge(Duration olderThan, int max);

    record NewEntry(
            UUID id,
            UUID shopId,
            int pushCode,
            String channelOrderId,
            String channelStatus,
            Instant channelUpdateTime,
            String payload) {
    }

    // Chỉ ID và mã đơn: mọi dữ liệu khác đọc lại trong context Workspace.
    record ClaimedEntry(UUID workspaceId, UUID id, UUID shopId, String channelOrderId) {
    }
}
