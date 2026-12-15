package io.github.hoangduoc0603.commercehub.connector.application;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

// Webhook inbox (case 6, F5.2a, F5.2b). Giá trị production và lý do ở application.yaml.
@ConfigurationProperties("connector.webhook")
public record WebhookProperties(
        // Lease của một lô dòng inbox. Hạn chót gọi sàn là 80% của nó, tính từ lúc nhận lô (CallDeadline, case 7).
        Duration leaseTtl,
        // Số dòng tối đa một instance nhận mỗi vòng.
        int batchSize,
        // Số Shop xử lý song song trong một lô (mỗi Shop là một chuỗi lời gọi sàn).
        int maxConcurrent,
        // Lỗi quá chừng này lần thì bỏ dòng (Abandoned); đối soát kéo lại đơn.
        int maxAttempts,
        SyncProperties.Backoff backoff,
        // Dòng Done/Abandoned cũ hơn chừng này thì xóa. Phải dài hơn khoảng đối soát nhìn lại (F5.2b), nếu không
        // push đã nhận bị đếm nhầm là mất.
        Duration retention,
        // Push tới chậm hơn update_time của đơn tối đa chừng này vẫn không bị đối soát tính là mất.
        Duration reconciliationGrace,
        Scheduler scheduler) {

    public record Scheduler(boolean enabled, long pollIntervalMs, long purgeIntervalMs) {
    }
}
