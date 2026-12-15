package io.github.hoangduoc0603.commercehub.connector.adapter.in.scheduling;

import io.github.hoangduoc0603.commercehub.connector.application.SyncProperties;
import io.github.hoangduoc0603.commercehub.connector.application.port.in.WebhookWorker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

// Vòng lặp xử lý webhook inbox của instance (case 6). Chu kỳ ngắn (1 s) vì đây là đường nhanh của đơn mới (N2: p95
// dưới 10 s qua webhook). Test tắt bean này để tự gọi WebhookWorker.
@Component
@ConditionalOnProperty(name = "connector.webhook.scheduler.enabled", havingValue = "true", matchIfMissing = true)
class WebhookScheduler {

    private static final Logger log = LoggerFactory.getLogger(WebhookScheduler.class);

    private final WebhookWorker worker;
    private final SyncProperties sync;

    WebhookScheduler(WebhookWorker worker, SyncProperties sync) {
        this.worker = worker;
        this.sync = sync;
    }

    // Còn dòng thì chạy lô tiếp ngay, không chờ chu kỳ: lúc flash sale inbox dồn nhanh hơn một lô mỗi giây. Dòng lỗi
    // đã lùi lịch nên vòng lặp dừng khi chỉ còn dòng chưa tới hạn.
    @Scheduled(fixedDelayString = "${connector.webhook.scheduler.poll-interval-ms}")
    void tick() {
        try {
            while (worker.processDueOnce(sync.instanceId()) > 0) {
                // Lặp tới khi hết dòng tới hạn.
            }
        } catch (RuntimeException e) {
            log.error("Webhook tick failed", e);
        }
    }

    @Scheduled(fixedDelayString = "${connector.webhook.scheduler.purge-interval-ms}",
            initialDelayString = "${connector.webhook.scheduler.purge-interval-ms}")
    void purge() {
        try {
            int deleted = worker.purgeOld();
            if (deleted > 0) {
                log.info("Purged {} old webhook inbox rows", deleted);
            }
        } catch (RuntimeException e) {
            log.error("Webhook inbox purge failed", e);
        }
    }
}
