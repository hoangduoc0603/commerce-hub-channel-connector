package io.github.hoangduoc0603.commercehub.connector;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.hoangduoc0603.commercehub.connector.FakeMarketplace.Gate;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceAuth;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceUnavailableException;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.RefreshTokenRejectedException;
import io.github.hoangduoc0603.commercehub.connector.domain.Shop;
import io.github.hoangduoc0603.commercehub.connector.domain.TokenGrant;
import io.github.hoangduoc0603.commercehub.connector.domain.TokenPair;
import org.jspecify.annotations.Nullable;

// Sàn giả ở cổng MarketplaceAuth, làm ĐÚNG kiểu xoay vòng của Shopee (SRS 8.2, SIM-05, AS-12): mỗi lần refresh cấp cặp mới và
// refresh token vừa dùng mất hiệu lực ngay, nên lần thứ hai dùng cùng refresh token bị từ chối. Không xoay vòng thì
// test single-flight không bắt được gì.
// Đếm mọi lời gọi refresh (AC F2.2a: "Simulator ghi nhận đúng 1 lần gọi refresh").
final class FakeMarketplaceAuth implements MarketplaceAuth {

    static final Duration ACCESS_TTL = Duration.ofHours(4);
    static final Duration REFRESH_TTL = Duration.ofDays(30);

    private final Map<String, ShopState> shops = new ConcurrentHashMap<>();

    private static final class ShopState {
        final AtomicInteger calls = new AtomicInteger();
        final AtomicInteger failuresLeft = new AtomicInteger();
        volatile @Nullable Gate gate;
        volatile boolean loseNextResponse;
        // Chỉ đọc, ghi trong synchronized (this).
        int generation;
        @Nullable String validRefreshToken;
        @Nullable TokenPair current;
    }

    void reset() {
        shops.values().forEach(state -> {
            Gate gate = state.gate;
            if (gate != null) {
                gate.open();
            }
        });
        shops.clear();
    }

    // Luồng kết nối Shop: sàn cấp cặp token đầu tiên, access token còn accessExpiresIn.
    TokenGrant connect(String channelShopId, Duration accessExpiresIn) {
        ShopState state = shops.computeIfAbsent(channelShopId, k -> new ShopState());
        synchronized (state) {
            TokenPair tokens = tokens(channelShopId, 0);
            state.validRefreshToken = tokens.refreshToken();
            state.current = tokens;
            Instant now = Instant.now();
            return new TokenGrant(tokens, now.plus(accessExpiresIn), now.plus(REFRESH_TTL));
        }
    }

    int refreshCalls(String channelShopId) {
        ShopState state = shops.get(channelShopId);
        return state == null ? 0 : state.calls.get();
    }

    // Cặp token mà sàn coi là mới nhất.
    @Nullable TokenPair current(String channelShopId) {
        ShopState state = shops.get(channelShopId);
        synchronized (state) {
            return state.current;
        }
    }

    // Nhà bán thu hồi ủy quyền trên sàn, hoặc refresh token hết hạn: mọi lần refresh sau bị từ chối.
    void revoke(String channelShopId) {
        ShopState state = shops.get(channelShopId);
        synchronized (state) {
            state.validRefreshToken = null;
        }
    }

    // Lời gọi refresh KẾ TIẾP của Shop này dừng ở cổng (trước khi sàn xử lý) tới khi test mở.
    Gate blockNextRefresh(String channelShopId) {
        Gate gate = new Gate();
        shops.get(channelShopId).gate = gate;
        return gate;
    }

    // `times` lời gọi kế tiếp lỗi tạm thời (5xx) TRƯỚC khi sàn xử lý: refresh token không đổi.
    void failNextRefreshes(String channelShopId, int times) {
        shops.get(channelShopId).failuresLeft.set(times);
    }

    // Lời gọi kế tiếp: sàn xoay vòng xong nhưng response mất trên đường về (timeout phía connector).
    void loseNextResponse(String channelShopId) {
        shops.get(channelShopId).loseNextResponse = true;
    }

    @Override
    public TokenGrant refresh(Shop shop, String refreshToken) {
        ShopState state = shops.get(shop.channelShopId());
        state.calls.incrementAndGet();
        Gate gate = state.gate;
        if (gate != null) {
            state.gate = null;
            gate.pass();
        }
        if (state.failuresLeft.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
            throw new MarketplaceUnavailableException("Simulated 503 (FakeMarketplaceAuth)");
        }
        TokenGrant grant;
        synchronized (state) {
            if (!refreshToken.equals(state.validRefreshToken)) {
                throw new RefreshTokenRejectedException("error_auth: Invalid refresh_token.");
            }
            state.generation++;
            TokenPair tokens = tokens(shop.channelShopId(), state.generation);
            state.validRefreshToken = tokens.refreshToken();
            state.current = tokens;
            Instant now = Instant.now();
            grant = new TokenGrant(tokens, now.plus(ACCESS_TTL), now.plus(REFRESH_TTL));
        }
        if (state.loseNextResponse) {
            state.loseNextResponse = false;
            throw new MarketplaceUnavailableException("Simulated read timeout after the marketplace rotated");
        }
        return grant;
    }

    private static TokenPair tokens(String channelShopId, int generation) {
        return new TokenPair("acc-" + channelShopId + "-" + generation, "ref-" + channelShopId + "-" + generation);
    }
}
