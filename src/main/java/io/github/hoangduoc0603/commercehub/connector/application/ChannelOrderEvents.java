package io.github.hoangduoc0603.commercehub.connector.application;

import java.time.Clock;

import io.github.hoangduoc0603.commercehub.connector.application.port.out.ChannelOrderSynced;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.IdGenerator;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceOrders.ChannelOrder;
import io.github.hoangduoc0603.commercehub.connector.domain.ChannelIds;
import io.github.hoangduoc0603.commercehub.connector.domain.Shop;
import org.springframework.stereotype.Component;

// Dựng ChannelOrderSynced từ đơn của sàn (ngoài lõi case 2; Claude viết).
@Component
public class ChannelOrderEvents {

    private final IdGenerator ids;
    private final Clock clock;

    ChannelOrderEvents(IdGenerator ids, Clock clock) {
        this.ids = ids;
        this.clock = clock;
    }

    // syncSource: ChannelOrderSynced.POLL hoặc BACKFILL.
    public ChannelOrderSynced from(Shop shop, ChannelOrder order, String syncSource) {
        var orderId = ChannelIds.orderId(shop.id(), order.channelOrderId());
        var recipient = order.recipient() == null ? null : new ChannelOrderSynced.Recipient(
                order.recipient().name(), order.recipient().phone(), order.recipient().addressText());
        var lines = order.lines().stream().map(line -> {
            var listingId = ChannelIds.listingId(shop.id(), line.channelProductId(), line.channelVariantId());
            return new ChannelOrderSynced.Line(
                    ChannelIds.orderLineId(orderId, listingId), listingId, line.channelProductId(),
                    line.channelVariantId(), line.sellerSku(), line.itemName(), line.quantity(),
                    line.cancelledQuantity(), line.lineAmountMinor());
        }).toList();
        return new ChannelOrderSynced(
                ids.next(), clock.instant(), shop.workspaceId(), orderId, shop.id(), shop.marketplace(),
                order.channelOrderId(), order.channelStatus(), order.status(), order.cancellationRequested(),
                order.createdAt(), order.updateTime(), syncSource, order.cod(), order.totalAmountMinor(),
                order.currency(), recipient, lines);
    }
}
