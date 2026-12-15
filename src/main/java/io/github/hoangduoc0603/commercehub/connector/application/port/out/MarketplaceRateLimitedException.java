package io.github.hoangduoc0603.commercehub.connector.application.port.out;

import java.time.Duration;

// Không được gọi sàn cho Shop này trước retryAfter (case 8, N8): sàn vừa trả 429, hoặc bộ giới hạn của connector biết
// hạn mức của Shop đã dùng hết lâu hơn mức được phép chờ. Không phải lỗi của sàn hay của Shop: nơi gọi hoãn việc tới
// đúng lúc đó, không tăng số lần lỗi, không thử lại sớm hơn.
// Là MarketplaceUnavailableException để nơi gọi chưa biết tới case 8 vẫn coi là lỗi tạm thời và lùi lịch.
public class MarketplaceRateLimitedException extends MarketplaceUnavailableException {

    private final Duration retryAfter;

    public MarketplaceRateLimitedException(String message, Duration retryAfter) {
        super(message + " (retry after " + retryAfter.toMillis() + " ms)");
        this.retryAfter = retryAfter;
    }

    public Duration retryAfter() {
        return retryAfter;
    }
}
