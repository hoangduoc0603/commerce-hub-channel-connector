package io.github.hoangduoc0603.commercehub.connector.application.port.out;

// Sàn từ chối refresh token: đã dùng rồi, hết hạn hoặc bị thu hồi (Shopee: error_auth "Invalid refresh_token.", AS-12).
// Lỗi vĩnh viễn: thử lại không bao giờ thành công (F2.2a).
public class RefreshTokenRejectedException extends RuntimeException {

    public RefreshTokenRejectedException(String message) {
        super(message);
    }
}
