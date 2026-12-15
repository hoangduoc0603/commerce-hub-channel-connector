package io.github.hoangduoc0603.commercehub.connector.application;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceOrders.ChannelOrder;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.WebhookInbox;
import io.github.hoangduoc0603.commercehub.connector.domain.Shop;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

// Đo webhook bị mất (F5.2b): "số đơn mà đối soát phát hiện thiếu". Việc ORDER định kỳ (case 2) đã kéo bù mọi đơn,
// kể cả đơn mà webhook không bao giờ tới (N4); ở đây chỉ ĐẾM những đơn kéo bù thấy mà inbox chưa có push nào với
// update_time ≥ bản của sàn. Khác 0 nghĩa là webhook đã mất hoặc tới quá trễ.
//
// Mỗi đơn chỉ được xét ở MỘT lần poll: lần poll có checkpoint cũ c và mới t chỉ xét đơn có update_time trong
// (c − grace, t − grace]. Các khoảng này nối tiếp, không chồng nhau, dù cửa sổ kéo có chồng lấn 10 phút (F5.2b).
// grace: push hợp lệ có thể tới sau khi poll đã chạy vài giây; đơn quá gần t được để lần poll sau xét.
@Component
class WebhookReconciliation {

    private static final Logger log = LoggerFactory.getLogger(WebhookReconciliation.class);

    private final WebhookInbox inbox;
    private final WebhookProperties properties;
    private final MeterRegistry meters;

    WebhookReconciliation(WebhookInbox inbox, WebhookProperties properties, MeterRegistry meters) {
        this.inbox = inbox;
        this.properties = properties;
        this.meters = meters;
    }

    // Trong Workspace của Shop. previousCheckpoint, windowTo: checkpoint trước và sau lần poll này.
    // Không ném: đây chỉ là phép đo. Đếm lỗi (DB chập chờn) không được làm hỏng việc kéo đơn, vì việc hỏng thì kéo lại
    // và gửi lại cả cửa sổ.
    void check(Shop shop, List<ChannelOrder> orders, Instant previousCheckpoint, Instant windowTo) {
        try {
            count(shop, orders, previousCheckpoint, windowTo);
        } catch (RuntimeException e) {
            log.warn("Could not count orders without a webhook for shop {}: {}", shop.id(), e.toString());
        }
    }

    private void count(Shop shop, List<ChannelOrder> orders, Instant previousCheckpoint, Instant windowTo) {
        Instant from = previousCheckpoint.minus(properties.reconciliationGrace());
        Instant to = windowTo.minus(properties.reconciliationGrace());
        List<ChannelOrder> owned = orders.stream()
                .filter(o -> o.updateTime().isAfter(from) && !o.updateTime().isAfter(to))
                .toList();
        if (owned.isEmpty()) {
            return;
        }
        Map<String, Instant> pushed = inbox.latestPushed(shop.id(),
                owned.stream().map(ChannelOrder::channelOrderId).toList());
        long missing = owned.stream()
                .filter(o -> {
                    Instant latest = pushed.get(o.channelOrderId());
                    return latest == null || latest.isBefore(o.updateTime());
                })
                .count();
        if (missing > 0) {
            Counter.builder("connector.reconciliation.found.missing")
                    .description("Đơn mà đối soát thấy thay đổi nhưng webhook không báo (F5.2b)")
                    .tag("marketplace", shop.marketplace())
                    .register(meters)
                    .increment(missing);
            log.info("Reconciliation found {} order change(s) of shop {} without a webhook", missing, shop.id());
        }
    }
}
