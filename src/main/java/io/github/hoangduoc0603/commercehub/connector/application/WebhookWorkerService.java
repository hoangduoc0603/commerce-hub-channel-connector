package io.github.hoangduoc0603.commercehub.connector.application;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;

import io.github.hoangduoc0603.commercehub.connector.application.port.in.WebhookWorker;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.ChannelOrderPublisher;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.ChannelOrderSynced;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceRateLimitedException;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceOrders;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.ShopRepository;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.WebhookInbox;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.WebhookInbox.ClaimedEntry;
import io.github.hoangduoc0603.commercehub.connector.domain.Shop;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

// Xử lý webhook inbox (case 6, F5.2a, BR-31). Một lô:
//   1. Nhận tối đa batch-size dòng tới hạn (lease, SKIP LOCKED: hai instance không nhận trùng).
//   2. Gom theo Shop, trong mỗi Shop gom theo đơn: 5 push cho cùng một đơn trong lô chỉ tốn một mã trong
//      get_order_detail (chống trùng lớp 2, sau UNIQUE của bảng).
//   3. Lấy chi tiết MỚI NHẤT từ API, không dùng trạng thái trong push (BR-31): push tới sai thứ tự cũng không làm lùi
//      Order. order chỉ áp khi channelUpdateTime ≥ bản đang lưu (case 1, chống trùng lớp 3).
//   4. Gửi Kafka (chờ ack) RỒI mới đánh dấu Done. Chết giữa hai bước thì lease hết hạn, lô được xử lý lại và event
//      được gửi lại: at-least-once, vô hại nhờ bước 3.
// Lỗi gọi sàn hay Kafka: lùi lịch theo backoff, quá max-attempts thì bỏ (Abandoned); đối soát (F5.2b) kéo lại đơn.
@Service
class WebhookWorkerService implements WebhookWorker {

    private static final Logger log = LoggerFactory.getLogger(WebhookWorkerService.class);
    // Giới hạn của get_order_detail (SIM-08).
    private static final int DETAIL_BATCH = 50;
    private static final int PURGE_BATCH = 10_000;

    private final WebhookInbox inbox;
    private final ShopRepository shops;
    private final MarketplaceOrders marketplace;
    private final ChannelOrderEvents events;
    private final ChannelOrderPublisher publisher;
    private final WebhookProperties properties;
    private final Counter abandoned;

    WebhookWorkerService(WebhookInbox inbox, ShopRepository shops, MarketplaceOrders marketplace,
                         ChannelOrderEvents events, ChannelOrderPublisher publisher, WebhookProperties properties,
                         MeterRegistry meters) {
        this.inbox = inbox;
        this.shops = shops;
        this.marketplace = marketplace;
        this.events = events;
        this.publisher = publisher;
        this.properties = properties;
        this.abandoned = Counter.builder("connector.webhook.abandoned")
                .description("Dòng webhook inbox bị bỏ sau max-attempts lần lỗi; đối soát kéo lại đơn")
                .register(meters);
    }

    private record ShopKey(UUID workspaceId, UUID shopId) {
    }

    @Override
    public int processDueOnce(String instanceId) {
        List<ClaimedEntry> claimed = inbox.claimDue(instanceId, properties.batchSize());
        if (claimed.isEmpty()) {
            return 0;
        }
        // Lease tính từ lúc nhận, nên hạn chót cũng vậy: Shop phải chờ slot (semaphore) vẫn dùng chung hạn này.
        Instant deadline = Instant.now().plus(properties.leaseTtl().multipliedBy(4).dividedBy(5));
        Map<ShopKey, List<ClaimedEntry>> byShop = new LinkedHashMap<>();
        for (ClaimedEntry entry : claimed) {
            byShop.computeIfAbsent(new ShopKey(entry.workspaceId(), entry.shopId()), k -> new ArrayList<>()).add(entry);
        }
        Semaphore slots = new Semaphore(properties.maxConcurrent());
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            byShop.forEach((shop, entries) -> executor.execute(() -> {
                slots.acquireUninterruptibly();
                try {
                    // ScopedValue không tự sang luồng khác: khai Workspace và hạn chót bên trong task.
                    CurrentWorkspace.callIn(shop.workspaceId(), () -> {
                        processShop(instanceId, shop.shopId(), entries, deadline);
                        return null;
                    });
                } finally {
                    slots.release();
                }
            }));
        }
        return claimed.size();
    }

    // Không ném: một Shop lỗi không được ảnh hưởng Shop khác trong lô.
    private void processShop(String instanceId, UUID shopId, List<ClaimedEntry> entries, Instant deadline) {
        List<UUID> ids = entries.stream().map(ClaimedEntry::id).toList();
        try {
            Optional<Shop> shop = shops.find(shopId);
            if (shop.isEmpty() || !shop.get().isActive()) {
                // Shop đã ngắt kết nối sau khi push tới: không còn token để gọi sàn, và không cần nữa.
                markDone(ids, instanceId, shopId);
                return;
            }
            List<String> orderIds = entries.stream().map(ClaimedEntry::channelOrderId).distinct().toList();
            List<ChannelOrderSynced> synced = CallDeadline.callWithin(deadline, () -> fetch(shop.get(), orderIds));
            publisher.publish(synced);
            markDone(ids, instanceId, shopId);
        } catch (MarketplaceRateLimitedException e) {
            // Case 8: Shop chưa tới lượt gọi sàn. Hẹn lại đúng lúc đó, không tăng attempts: bị giới hạn lâu không được
            // đẩy dòng tới Abandoned.
            log.info("Webhooks of shop {} are rate limited, postponed by {}: {}", shopId, e.retryAfter(),
                    e.getMessage());
            try {
                inbox.postpone(ids, instanceId, e.retryAfter());
            } catch (RuntimeException e2) {
                log.error("Could not postpone webhooks of shop {}; they will be claimed again when the lease "
                        + "expires", shopId, e2);
            }
        } catch (RuntimeException e) {
            log.warn("Could not process {} webhook(s) of shop {}, retrying later: {}", ids.size(), shopId,
                    e.toString());
            try {
                int gaveUp = inbox.retryLater(ids, instanceId);
                if (gaveUp > 0) {
                    abandoned.increment(gaveUp);
                    log.error("Abandoned {} webhook(s) of shop {} after {} attempts; reconciliation will pull the "
                            + "orders", gaveUp, shopId, properties.maxAttempts());
                }
            } catch (RuntimeException e2) {
                log.error("Could not reschedule webhooks of shop {}; they will be claimed again when the lease "
                        + "expires", shopId, e2);
            }
        }
    }

    // Đơn không còn trên sàn (mã sai) thì sàn không trả về: không có gì để gửi, dòng vẫn Done.
    private List<ChannelOrderSynced> fetch(Shop shop, List<String> orderIds) {
        List<ChannelOrderSynced> result = new ArrayList<>(orderIds.size());
        for (int start = 0; start < orderIds.size(); start += DETAIL_BATCH) {
            int end = Math.min(start + DETAIL_BATCH, orderIds.size());
            for (var order : marketplace.getDetails(shop, orderIds.subList(start, end))) {
                result.add(events.from(shop, order, ChannelOrderSynced.WEBHOOK));
            }
        }
        return result;
    }

    private void markDone(List<UUID> ids, String instanceId, UUID shopId) {
        int done = inbox.markDone(ids, instanceId);
        if (done < ids.size()) {
            // Lease hết hạn trước khi xong (sàn chậm): instance khác sẽ xử lý lại, event gửi trùng vô hại.
            log.warn("Lost the lease of {} of {} webhook(s) of shop {} before marking them done", ids.size() - done,
                    ids.size(), shopId);
        }
    }

    @Override
    public int purgeOld() {
        int total = 0;
        int deleted;
        do {
            deleted = inbox.purge(properties.retention(), PURGE_BATCH);
            total += deleted;
        } while (deleted == PURGE_BATCH);
        return total;
    }
}
