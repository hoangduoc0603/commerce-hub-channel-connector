package io.github.hoangduoc0603.commercehub.connector.domain;

import java.time.Instant;
import java.util.UUID;

import org.jspecify.annotations.Nullable;

// Một dòng shop_authorization, token đã giải mã.
public record ShopAuthorization(
        UUID workspaceId,
        UUID shopId,
        TokenPair tokens,
        Instant accessExpiresAt,
        Instant refreshExpiresAt,
        // Mọi lần ghi đều so với số này (compare-and-set).
        long tokenVersion,
        // Instance đang giữ quyền refresh và hạn của quyền đó. null: không ai giữ.
        @Nullable String refreshOwner,
        @Nullable Instant refreshUntil) {
}
