package io.github.hoangduoc0603.commercehub.connector.adapter.out.shopee;

import java.time.Duration;

import org.jspecify.annotations.Nullable;

// Sàn trả 429 (AS-15): Shop × nhóm endpoint đã vượt hạn mức. Chỉ sống trong adapter: ShopeeResilience ghi Retry-After
// vào bộ giới hạn rồi đổi thành MarketplaceRateLimitedException của cổng.
// Cố ý KHÔNG là MarketplaceUnavailableException: circuit breaker ghi lỗi theo loại đó, mà 429 của một Shop không nói gì
// về sức khỏe của sàn (case 8). Breaker bỏ qua loại này (ignoreExceptions).
final class ShopeeThrottledException extends RuntimeException {

    // null: sàn không gửi header Retry-After.
    private final @Nullable Duration retryAfter;

    ShopeeThrottledException(String message, @Nullable Duration retryAfter) {
        super(message);
        this.retryAfter = retryAfter;
    }

    @Nullable Duration retryAfter() {
        return retryAfter;
    }
}
