package io.github.hoangduoc0603.commercehub.connector.application;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

// Cấu hình hàng đợi việc (ADR-0015). Giá trị mặc định ở application.yaml; test đè ở src/test/resources/config.
// Chủ repo thêm hoặc bỏ thuộc tính tùy thiết kế.
@ConfigurationProperties("connector.sync")
public record SyncProperties(
        // Giá trị ghi vào lease_owner. Mỗi TIẾN TRÌNH phải khác nhau, kể cả container khởi động lại trong cùng pod.
        String instanceId,
        // Thời hạn lease. Phải dài hơn thời gian tối đa của một đơn vị việc: lease không được gia hạn (ADR-0015).
        Duration leaseTtl,
        // Số việc tối đa một instance chạy cùng lúc (ADR-0015, "song song có giới hạn").
        int maxConcurrent,
        Backoff backoff,
        Order order,
        Scheduler scheduler) {

    // Lỗi tạm thời hoặc 429 thì lùi next_run_at (ADR-0015).
    public record Backoff(Duration initial, Duration max) {

        // initial, 2 × initial, 4 × initial… tới trần max. previousFailures: số lần lỗi liên tiếp TRƯỚC lần này.
        public Duration delayAfter(int previousFailures) {
            // Chặn số mũ để phép dịch bit và phép nhân không tràn.
            Duration delay = initial.multipliedBy(1L << Math.min(previousFailures, 20));
            return delay.compareTo(max) < 0 ? delay : max;
        }
    }

    // Việc ORDER (spec G1, mục "channel-connector", F5.2b, F2.4a).
    public record Order(
            // Chu kỳ poll khi đã đuổi kịp.
            Duration period,
            // Cộng ngẫu nhiên [0, jitter] vào chu kỳ để các Shop không dồn cùng mốc.
            Duration jitter,
            // Cửa sổ kế bắt đầu từ checkpoint − overlap.
            Duration overlap,
            // Độ dài tối đa một đơn vị việc khi kéo bù (luôn ≤ 15 ngày của Shopee).
            Duration chunk) {
    }

    // Vòng lặp nhận việc. Test tắt để tự gọi SyncWorker.
    public record Scheduler(boolean enabled, long pollIntervalMs) {
    }
}
