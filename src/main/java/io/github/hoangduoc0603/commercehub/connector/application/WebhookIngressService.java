package io.github.hoangduoc0603.commercehub.connector.application;

import java.util.List;

import io.github.hoangduoc0603.commercehub.connector.application.port.in.WebhookReceiver;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.IdGenerator;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.ShopRepository;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.ShopRepository.ShopRef;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.WebhookInbox;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.WebhookInbox.NewEntry;
import org.springframework.stereotype.Service;

// Phần "ghi bền" của endpoint webhook (BR-30): một câu tìm Shop, một câu INSERT, không gọi sàn. Endpoint chỉ trả 2xx
// sau khi method này trả về bình thường, tức dòng inbox đã commit.
@Service
class WebhookIngressService implements WebhookReceiver {

    private final ShopRepository shops;
    private final WebhookInbox inbox;
    private final IdGenerator ids;

    WebhookIngressService(ShopRepository shops, WebhookInbox inbox, IdGenerator ids) {
        this.shops = shops;
        this.inbox = inbox;
        this.ids = ids;
    }

    @Override
    public Outcome orderChanged(OrderPush push) {
        List<ShopRef> matches = shops.findActiveByChannelShopId(push.marketplace(), push.channelShopId());
        if (matches.isEmpty()) {
            return Outcome.UNKNOWN_SHOP;
        }
        boolean stored = false;
        for (ShopRef shop : matches) {
            NewEntry entry = new NewEntry(ids.next(), shop.shopId(), push.pushCode(), push.channelOrderId(),
                    push.channelStatus(), push.channelUpdateTime(), push.payload());
            stored |= CurrentWorkspace.callIn(shop.workspaceId(), () -> inbox.add(entry));
        }
        return stored ? Outcome.STORED : Outcome.DUPLICATE;
    }
}
