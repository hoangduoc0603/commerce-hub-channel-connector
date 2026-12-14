package io.github.hoangduoc0603.commercehub.connector.application.port.out;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import org.jspecify.annotations.Nullable;

// Hàng đợi việc trong PostgreSQL (bảng sync_cursor, ADR-0015). Vòng đời một việc: claimDue → (làm việc, không giữ
// transaction) → complete hoặc retryLater. Pod chết giữa chừng thì không gọi gì cả; lease tự hết hạn.
public interface SyncQueue {

    // Nhận tối đa max việc đã tới hạn cho instanceId. Hai instance gọi cùng lúc không bao giờ nhận cùng một việc.
    List<ClaimedSync> claimDue(String instanceId, int max);

    // Xong một đơn vị việc: dời checkpoint, đặt lần chạy sau (tính từ bây giờ, theo đồng hồ DB) và nhả lease.
    // checkpoint null: giữ nguyên (việc TOKEN không có checkpoint).
    // false: instanceId không còn giữ lease, KHÔNG có gì được ghi.
    boolean complete(ClaimedSync sync, String instanceId, @Nullable Instant checkpoint, Duration nextRunIn);

    // Việc lỗi: giữ checkpoint, tăng số lần lỗi liên tiếp, lùi lịch và nhả lease. false: như trên.
    boolean retryLater(ClaimedSync sync, String instanceId, Duration nextRunIn);

    // Chỉ ID: mọi dữ liệu khác đọc lại trong context Workspace của việc (ADR-0010, ADR-0015).
    record ClaimedSync(UUID workspaceId, UUID shopId, String kind) {
    }
}
