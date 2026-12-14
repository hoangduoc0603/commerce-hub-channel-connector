package io.github.hoangduoc0603.commercehub.connector.adapter.out.shopee;

// Sàn trả lỗi mà thử lại không làm thay đổi kết quả: tham số sai, chữ ký sai, token của Shop hỏng, không có quyền…
// Lỗi tạm thời (5xx, 429, error_server, lỗi mạng) là MarketplaceUnavailableException, không phải lớp này.
// Mã error và HTTP status đi kèm để nơi gọi phân loại tiếp (AS-12: quyết định theo error, không theo status).
public class ShopeeApiException extends RuntimeException {

    private final int httpStatus;
    private final String error;

    ShopeeApiException(int httpStatus, String error, String message, String requestId) {
        super("Shopee error %s (HTTP %d, request_id %s): %s".formatted(error, httpStatus, requestId, message));
        this.httpStatus = httpStatus;
        this.error = error;
    }

    public int httpStatus() {
        return httpStatus;
    }

    public String error() {
        return error;
    }
}
