package io.github.hoangduoc0603.commercehub.connector.application.port.out;

import java.time.Instant;
import java.util.List;

import io.github.hoangduoc0603.commercehub.connector.domain.Shop;
import org.jspecify.annotations.Nullable;

// Cổng ra tới API đơn hàng của sàn, đã bỏ dáng riêng của từng sàn (N13). Adapter Shopee (gọi marketplace-sim) làm sau
// case 2; test dùng FakeMarketplace. Giới hạn dưới đây là giới hạn của Shopee (SIM-08), adapter nào cũng phải giữ.
public interface MarketplaceOrders {

    // Mã các đơn có update_time trong [from, to], từng trang. cursor null: trang đầu.
    // Giới hạn: from < to, to − from ≤ 15 ngày. Thứ tự trong và giữa các trang KHÔNG theo update_time (sàn không hứa).
    // Ném MarketplaceUnavailableException khi sàn lỗi tạm thời hoặc trả 429.
    OrderIdPage listUpdated(Shop shop, Instant from, Instant to, @Nullable String cursor);

    // Chi tiết đơn. Tối đa 50 mã mỗi lần. Ném MarketplaceUnavailableException như trên.
    List<ChannelOrder> getDetails(Shop shop, List<String> channelOrderIds);

    // nextCursor null: hết trang.
    record OrderIdPage(List<String> channelOrderIds, @Nullable String nextCursor) {
    }

    // Đơn đã được adapter ánh xạ trạng thái (SRS 4.1, BR-32, BR-33).
    record ChannelOrder(
            String channelOrderId,
            String channelStatus,
            // null khi không ánh xạ được (BR-33).
            @Nullable String status,
            boolean cancellationRequested,
            Instant createdAt,
            Instant updateTime,
            boolean cod,
            long totalAmountMinor,
            String currency,
            @Nullable Recipient recipient,
            List<Line> lines) {
    }

    record Recipient(String name, String phone, String addressText) {

        // PII không ra log (N11).
        @Override
        public String toString() {
            return "Recipient[redacted]";
        }
    }

    record Line(
            String channelProductId,
            @Nullable String channelVariantId,
            String sellerSku,
            String itemName,
            int quantity,
            int cancelledQuantity,
            long lineAmountMinor) {
    }
}
