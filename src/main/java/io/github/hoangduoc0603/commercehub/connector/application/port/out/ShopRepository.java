package io.github.hoangduoc0603.commercehub.connector.application.port.out;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import io.github.hoangduoc0603.commercehub.connector.domain.Shop;

public interface ShopRepository {

    // Trong Workspace hiện tại (RLS).
    Optional<Shop> find(UUID shopId);

    // CHÉO Workspace (hàm SECURITY DEFINER): Shop Active ứng với shop_id của sàn, cho endpoint webhook, nơi chưa biết
    // Workspace (case 6). BR-08: tối đa một Shop.
    List<ShopRef> findActiveByChannelShopId(String marketplace, String channelShopId);

    record ShopRef(UUID workspaceId, UUID shopId) {
    }
}
