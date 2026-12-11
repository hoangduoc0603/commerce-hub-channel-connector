package io.github.hoangduoc0603.commercehub.connector.domain;

import java.util.UUID;

// Shop đã kết nối (bản rút gọn cho case 2: chưa có token, chưa có lý do ngắt kết nối).
public record Shop(UUID id, UUID workspaceId, String marketplace, String channelShopId, String status) {

    public boolean isActive() {
        return "Active".equals(status);
    }
}
