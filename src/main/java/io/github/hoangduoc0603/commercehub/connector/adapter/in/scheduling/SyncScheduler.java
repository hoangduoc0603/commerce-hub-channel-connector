package io.github.hoangduoc0603.commercehub.connector.adapter.in.scheduling;

import io.github.hoangduoc0603.commercehub.connector.application.SyncProperties;
import io.github.hoangduoc0603.commercehub.connector.application.port.in.SyncWorker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

// Vòng lặp nhận việc của instance (ADR-0015). Test tắt bean này (connector.sync.scheduler.enabled=false) để tự gọi
// SyncWorker với instanceId riêng cho mỗi "instance".
// fixedDelay: lần sau bắt đầu sau khi lần trước xong, nên một instance không chạy hai vòng chồng nhau.
@Component
@ConditionalOnProperty(name = "connector.sync.scheduler.enabled", havingValue = "true", matchIfMissing = true)
class SyncScheduler {

    private static final Logger log = LoggerFactory.getLogger(SyncScheduler.class);

    private final SyncWorker worker;
    private final SyncProperties properties;

    SyncScheduler(SyncWorker worker, SyncProperties properties) {
        this.worker = worker;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${connector.sync.scheduler.poll-interval-ms}")
    void tick() {
        try {
            worker.runDueOnce(properties.instanceId());
        } catch (RuntimeException e) {
            // Không để một vòng lỗi (DB mất kết nối…) làm chết lịch; vòng sau thử lại.
            log.error("Sync tick failed", e);
        }
    }
}
