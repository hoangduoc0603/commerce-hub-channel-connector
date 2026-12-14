package io.github.hoangduoc0603.commercehub.connector.application.port.out;

// Sàn lỗi tạm thời (5xx, timeout) hoặc từ chối vì quá giới hạn (429). Thử lại sau được (ADR-0015: lùi next_run_at).
public class MarketplaceUnavailableException extends RuntimeException {

    public MarketplaceUnavailableException(String message) {
        super(message);
    }

    public MarketplaceUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
