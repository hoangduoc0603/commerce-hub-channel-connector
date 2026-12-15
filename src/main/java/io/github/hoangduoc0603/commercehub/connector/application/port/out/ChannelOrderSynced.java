package io.github.hoangduoc0603.commercehub.connector.application.port.out;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import org.jspecify.annotations.Nullable;

// Event connector → order (topic channel.orders, key orderId). Theo danh mục event G1 (spec G1); order giữ bản chép
// của nó (ADR-0019). Mang TRẠNG THÁI ĐẦY ĐỦ của Order tại channelUpdateTime; order áp khi channelUpdateTime ≥ bản
// đang lưu (case 1), nên gửi lại một bản đã gửi là vô hại.
public record ChannelOrderSynced(
        UUID eventId,
        Instant occurredAt,
        UUID workspaceId,
        UUID orderId,
        UUID shopId,
        String marketplace,
        String channelOrderId,
        String channelStatus,
        @Nullable String status,
        boolean cancellationRequested,
        Instant channelCreatedAt,
        Instant channelUpdateTime,
        // "Poll" | "Backfill" | "Webhook"
        String syncSource,
        boolean cod,
        long totalAmountMinor,
        String currency,
        // PII: không log (N11).
        @Nullable Recipient recipient,
        List<Line> lines) {

    public static final String POLL = "Poll";
    public static final String BACKFILL = "Backfill";
    // Lấy chi tiết sau khi nhận webhook (case 6, F5.2a).
    public static final String WEBHOOK = "Webhook";

    public record Recipient(String name, String phone, String addressText) {

        @Override
        public String toString() {
            return "Recipient[redacted]";
        }
    }

    public record Line(
            UUID orderLineId,
            UUID listingId,
            String channelProductId,
            @Nullable String channelVariantId,
            String sellerSku,
            String itemName,
            int quantity,
            int cancelledQuantity,
            long lineAmountMinor) {
    }
}
