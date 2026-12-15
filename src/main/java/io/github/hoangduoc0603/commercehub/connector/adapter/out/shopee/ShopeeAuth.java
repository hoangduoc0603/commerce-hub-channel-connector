package io.github.hoangduoc0603.commercehub.connector.adapter.out.shopee;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Set;

import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceAuth;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.RefreshTokenRejectedException;
import io.github.hoangduoc0603.commercehub.connector.domain.Shop;
import io.github.hoangduoc0603.commercehub.connector.domain.TokenGrant;
import io.github.hoangduoc0603.commercehub.connector.domain.TokenPair;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

// Cổng MarketplaceAuth cho Shopee: RefreshAccessToken (F2.2a, BR-10). Nguồn: docs/research/2026-11-shopee-auth.md.
@Component
class ShopeeAuth implements MarketplaceAuth {

    static final String REFRESH_PATH = "/api/v2/auth/access_token/get";
    // Refresh token sống 30 ngày; response không có field hạn của refresh token.
    private static final Duration REFRESH_TTL = Duration.ofDays(30);
    // AS-11: expire_in lớn hơn mốc này thì là Unix timestamp, không phải số giây.
    private static final long EPOCH_THRESHOLD = 1_000_000_000L;
    // Lỗi nghĩa là refresh token này không bao giờ dùng được nữa (AS-12). error_auth chỉ tính khi nói về refresh token:
    // cùng mã đó còn dùng cho partner_id sai, mà coi lỗi cấu hình là vĩnh viễn thì mọi Shop bị ngắt kết nối.
    private static final Set<String> REJECTED = Set.of("refresh_token_expired", "error_shop_refresh_token",
            "shop_access_expired");

    private final ShopeeClient client;
    private final Clock clock;

    ShopeeAuth(ShopeeClient client, Clock clock) {
        this.client = client;
        this.clock = clock;
    }

    @Override
    public TokenGrant refresh(Shop shop, String refreshToken) {
        JsonNode body;
        try {
            long shopId = Long.parseLong(shop.channelShopId());
            body = client.postPublic(REFRESH_PATH, shopId, Map.of(
                    "refresh_token", refreshToken,
                    "partner_id", client.partnerId(),
                    "shop_id", shopId));
        } catch (ShopeeApiException e) {
            if (REJECTED.contains(e.error())
                    || ("error_auth".equals(e.error()) && e.getMessage().contains("refresh_token"))) {
                throw new RefreshTokenRejectedException(e.getMessage());
            }
            throw e;
        }
        Instant now = clock.instant();
        long expireIn = body.path("expire_in").asLong();
        Instant accessExpiresAt = expireIn > EPOCH_THRESHOLD
                ? Instant.ofEpochSecond(expireIn)
                : now.plusSeconds(expireIn);
        return new TokenGrant(
                new TokenPair(body.path("access_token").asString(), body.path("refresh_token").asString()),
                accessExpiresAt, now.plus(REFRESH_TTL));
    }
}
