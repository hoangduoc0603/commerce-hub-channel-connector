package io.github.hoangduoc0603.commercehub.connector.application;

import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import io.github.hoangduoc0603.commercehub.connector.application.port.out.ChannelOrderPublisher;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.ChannelOrderSynced;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceOrders;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.ShopRepository;
import io.github.hoangduoc0603.commercehub.connector.domain.Shop;
import io.github.hoangduoc0603.commercehub.connector.domain.SyncCursor;
import io.github.hoangduoc0603.commercehub.connector.domain.SyncWindow;
import org.springframework.stereotype.Component;

// Một đơn vị việc ORDER: kéo MỘT cửa sổ đơn từ sàn và gửi hết lên Kafka (F2.4a, F5.2b). Không biết gì về lease.
// KHÔNG @Transactional: lời gọi sàn có thể mất hàng chục giây (ADR-0015).
@Component
class OrderSync {

    // Giới hạn của get_order_detail (SIM-08).
    private static final int DETAIL_BATCH = 50;

    private final ShopRepository shops;
    private final MarketplaceOrders marketplace;
    private final ChannelOrderEvents events;
    private final ChannelOrderPublisher publisher;
    private final SyncProperties.Order properties;
    private final Clock clock;

    OrderSync(ShopRepository shops, MarketplaceOrders marketplace, ChannelOrderEvents events,
              ChannelOrderPublisher publisher, SyncProperties properties, Clock clock) {
        this.shops = shops;
        this.marketplace = marketplace;
        this.events = events;
        this.publisher = publisher;
        this.properties = properties.order();
        this.clock = clock;
    }

    // Trả về cửa sổ đã xong. Trả về bình thường nghĩa là MỌI đơn của cửa sổ đã được Kafka ack, nên nơi gọi được phép
    // dời checkpoint tới window.to(). Lỗi ở bất kỳ trang nào thì ném: các trang đã gửi sẽ được gửi lại ở lần sau, và
    // order áp lại bản trùng mà kết quả không đổi (version guard, case 1).
    SyncWindow run(SyncCursor cursor) {
        Shop shop = shops.find(cursor.shopId()).orElseThrow();
        SyncWindow window = SyncWindow.next(
                Objects.requireNonNull(cursor.checkpoint(), "ORDER sync without checkpoint"),
                clock.instant(), properties.overlap(), properties.chunk());
        String syncSource = window.caughtUp() ? ChannelOrderSynced.POLL : ChannelOrderSynced.BACKFILL;

        // Gửi theo trang để bộ nhớ không tăng theo số đơn của cửa sổ. Không dời checkpoint theo trang: sàn không hứa
        // thứ tự giữa các trang.
        String pageCursor = null;
        do {
            var page = marketplace.listUpdated(shop, window.from(), window.to(), pageCursor);
            publisher.publish(fetch(shop, page.channelOrderIds(), syncSource));
            pageCursor = page.nextCursor();
        } while (pageCursor != null);
        return window;
    }

    private List<ChannelOrderSynced> fetch(Shop shop, List<String> channelOrderIds, String syncSource) {
        List<ChannelOrderSynced> result = new ArrayList<>(channelOrderIds.size());
        for (int start = 0; start < channelOrderIds.size(); start += DETAIL_BATCH) {
            int end = Math.min(start + DETAIL_BATCH, channelOrderIds.size());
            for (var order : marketplace.getDetails(shop, channelOrderIds.subList(start, end))) {
                result.add(events.from(shop, order, syncSource));
            }
        }
        return result;
    }
}
