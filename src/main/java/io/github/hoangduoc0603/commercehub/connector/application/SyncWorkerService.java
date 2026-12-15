package io.github.hoangduoc0603.commercehub.connector.application;

import io.github.hoangduoc0603.commercehub.connector.application.port.in.SyncWorker;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceRateLimitedException;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceUnavailableException;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.SyncCursorRepository;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.SyncQueue;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.SyncQueue.ClaimedSync;
import io.github.hoangduoc0603.commercehub.connector.domain.SyncCursor;
import io.github.hoangduoc0603.commercehub.connector.domain.SyncWindow;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;

// Vòng đời của một việc trong hàng đợi (ADR-0015): nhận → làm → xong hoặc lùi lịch. Nội dung việc ORDER ở OrderSync,
// việc TOKEN ở TokenSync (case 4).
// Không method nào ở đây được @Transactional: mỗi lần chạm DB là một transaction ngắn riêng trong adapter.
@Service
class SyncWorkerService implements SyncWorker {
    private static final Logger log = LoggerFactory.getLogger(SyncWorkerService.class);

    private final SyncQueue syncQueue;
    private final SyncCursorRepository syncCursors;
    private final OrderSync orderSync;
    private final TokenSync tokenSync;
    private final SyncProperties properties;

    SyncWorkerService(SyncQueue syncQueue, SyncCursorRepository syncCursors, OrderSync orderSync,
                      TokenSync tokenSync, SyncProperties properties) {
        this.syncQueue = syncQueue;
        this.syncCursors = syncCursors;
        this.orderSync = orderSync;
        this.tokenSync = tokenSync;
        this.properties = properties;
    }

    // Kết quả một đơn vị việc. checkpoint null: loại việc không có checkpoint (TOKEN), giữ nguyên cột.
    private record Done(@Nullable Instant checkpoint, Duration nextRunIn) {
    }

    // Giới hạn song song nằm ở số việc nhận, không ở thread pool: việc đã nhận là lease đang chạy, nên không được nhận
    // rồi để xếp hàng. close() của executor chờ mọi việc xong.
    @Override
    public int runDueOnce(String instanceId) {
        List<ClaimedSync> claimed = syncQueue.claimDue(instanceId, properties.maxConcurrent());
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (ClaimedSync sync : claimed) {
                // ScopedValue không tự truyền sang luồng khác: khai Workspace bên trong task.
                executor.execute(() -> CurrentWorkspace.callIn(sync.workspaceId(), () -> {
                    runOne(instanceId, sync);
                    return null;
                }));
            }
        }
        return claimed.size();
    }

    // Không ném: một Shop lỗi không được ảnh hưởng Shop khác. Không ghi được cả kết quả lỗi (DB mất kết nối) thì chỉ
    // log: lease hết hạn rồi việc được nhận lại.
    private void runOne(String instanceId, ClaimedSync sync) {
        int previousFailures = 0;
        try {
            SyncCursor cursor = syncCursors.find(sync.workspaceId(), sync.shopId(), sync.kind()).orElseThrow();
            previousFailures = cursor.consecutiveFailures();
            // Lời gọi sàn phải xong trước khi lease hết hạn, còn chừa thời gian ghi kết quả (case 7).
            Instant deadline = Instant.now().plus(properties.leaseTtl().multipliedBy(4).dividedBy(5));
            Done done = CallDeadline.callWithin(deadline, () -> switch (sync.kind()) {
                case "ORDER" -> {
                    SyncWindow window = orderSync.run(cursor);
                    yield new Done(window.to(), nextRunIn(window));
                }
                case "TOKEN" -> new Done(null, tokenSync.run(cursor));
                default -> throw new IllegalStateException("No handler for sync kind " + sync.kind());
            });
            if (!syncQueue.complete(sync, instanceId, done.checkpoint(), done.nextRunIn())) {
                logLostLease(sync);
            }
        } catch (MarketplaceRateLimitedException e) {
            // Case 8: Shop chưa tới lượt gọi sàn. Hẹn đúng lúc được gọi lại, không tính là lỗi (backoff không dài thêm,
            // N4). Phần cửa sổ đã làm được gửi lại ở lần sau; order bỏ bản trùng (case 1).
            Duration delay = withJitter(e.retryAfter());
            log.info("{} is rate limited, postponed by {}: {}", sync, delay, e.getMessage());
            try {
                if (!syncQueue.postpone(sync, instanceId, delay)) {
                    logLostLease(sync);
                }
            } catch (RuntimeException e2) {
                log.error("Could not postpone {}; it will be claimed again when its lease expires", sync, e2);
            }
        } catch (RuntimeException e) {
            Duration delay = properties.backoff().delayAfter(previousFailures);
            logFailure(sync, previousFailures + 1, delay, e);
            try {
                if (!syncQueue.retryLater(sync, instanceId, delay)) {
                    logLostLease(sync);
                }
            } catch (RuntimeException e2) {
                log.error("Could not reschedule {}; it will be claimed again when its lease expires", sync, e2);
            }
        }
    }

    // Chỉ cộng thêm, không bao giờ sớm hơn retryAfter. Nhiều Shop bị chặn cùng lúc (sàn hạ hạn mức cho cả app) sẽ không
    // cùng tới hạn lại trong một khoảnh khắc.
    private static Duration withJitter(Duration retryAfter) {
        long spreadMillis = Math.min(retryAfter.toMillis() / 10, 5_000);
        return retryAfter.plusMillis(ThreadLocalRandom.current().nextLong(spreadMillis + 1));
    }

    // Còn tụt lại thì tới hạn lại ngay, nhưng vẫn trả chỗ: Shop đang kéo bù xếp hàng cùng các Shop khác sau mỗi đoạn.
    private Duration nextRunIn(SyncWindow window) {
        if (!window.caughtUp()) {
            return Duration.ZERO;
        }
        long jitterMillis = properties.order().jitter().toMillis();
        return properties.order().period().plusMillis(ThreadLocalRandom.current().nextLong(jitterMillis + 1));
    }

    // Lặp lại với cùng một Shop nghĩa là một đơn vị việc luôn dài hơn lease-ttl: Shop đó không bao giờ tiến lên.
    private static void logLostLease(ClaimedSync sync) {
        log.warn("Lost the lease of {} before finishing; nothing was saved, another instance takes over", sync);
    }

    private static void logFailure(ClaimedSync sync, int failures, Duration delay, RuntimeException e) {
        if (e instanceof MarketplaceUnavailableException) {
            log.warn("Marketplace unavailable for {} (failure {}), retrying in {}: {}", sync, failures, delay,
                    e.getMessage());
        } else {
            log.error("Sync {} failed (failure {}), retrying in {}", sync, failures, delay, e);
        }
    }
}
