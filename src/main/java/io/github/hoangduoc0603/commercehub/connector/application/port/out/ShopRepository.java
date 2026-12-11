package io.github.hoangduoc0603.commercehub.connector.application.port.out;

import java.util.Optional;
import java.util.UUID;

import io.github.hoangduoc0603.commercehub.connector.domain.Shop;

public interface ShopRepository {

    // Trong Workspace hiện tại (RLS).
    Optional<Shop> find(UUID shopId);
}
