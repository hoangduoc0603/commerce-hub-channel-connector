package io.github.hoangduoc0603.commercehub.connector.domain;

import java.time.Instant;
import java.util.UUID;

import org.jspecify.annotations.Nullable;

// Một việc đồng bộ của một Shop: một dòng của bảng sync_cursor (ADR-0015).
public record SyncCursor(
        UUID workspaceId,
        UUID shopId,
        // "ORDER" | "LISTING" | "TOKEN". Case 2 chỉ làm ORDER.
        String kind,
        // ORDER: time_to của cửa sổ đã xong, theo đồng hồ connector. Cột cho phép null; luồng kết nối Shop đặt
        // now − 30 ngày cho ORDER (F2.4a).
        @Nullable Instant checkpoint,
        Instant nextRunAt,
        // Instance đang giữ việc và hạn của lease. null: chưa ai giữ.
        @Nullable String leaseOwner,
        @Nullable Instant leaseUntil,
        // Số lần lỗi liên tiếp, quyết định lần lùi kế tiếp dài bao nhiêu.
        int consecutiveFailures) {
}
