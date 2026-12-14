package io.github.hoangduoc0603.commercehub.connector.application;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.core.io.Resource;

// Cấu hình token sàn (case 4, F2.2a, ADR-0016, ADR-0022). Giá trị mặc định ở application.yaml.
@ConfigurationProperties("connector.tokens")
public record TokenProperties(
        // Keyset Tink dạng JSON, cleartext (ADR-0016). Lab: file mount từ Sealed Secret.
        Resource keyset,
        // Làm mới khi access token còn ít hơn chừng này. Việc TOKEN tới hạn ở mốc hết hạn − refreshBefore.
        Duration refreshBefore,
        // Hạn của quyền refresh giữa các instance. Phải dài hơn nhiều so với timeout HTTP của lời gọi refresh: hết hạn
        // giữa chừng thì instance khác có thể gọi sàn với refresh token đã bị xoay vòng.
        Duration refreshClaimTtl,
        // Instance khác đang refresh: việc TOKEN quay lại sau chừng này để kiểm kết quả.
        Duration retryWhenBusy) {
}
