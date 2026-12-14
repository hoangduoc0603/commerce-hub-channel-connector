package io.github.hoangduoc0603.commercehub.connector;

import static io.github.hoangduoc0603.commercehub.connector.ConnectorDb.micros;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import io.github.hoangduoc0603.commercehub.connector.ConnectorDb.ShopRow;
import io.github.hoangduoc0603.commercehub.connector.ConnectorDb.ShopStatus;
import io.github.hoangduoc0603.commercehub.connector.OrderTopicReader.Published;
import io.github.hoangduoc0603.commercehub.connector.domain.TokenPair;
import org.junit.jupiter.api.Test;

// Adapter Shopee chạy đúng khi sàn khỏe (ngoài lõi case 7, Claude viết). Đường đi thật: SyncWorker → adapter → HTTP →
// FakeShopeeServer (kiểm chữ ký, token, giới hạn) → Kafka, PostgreSQL. Phải xanh trước và sau khi chủ repo thêm lớp
// chịu lỗi.
class ShopeeAdapterTests extends ShopeeTestSupport {

    static final Duration NORMAL = Duration.ofSeconds(20);

    // 130 đơn: 2 trang get_order_list (100 + 30), 3 lô get_order_detail (50 + 50 + 30). Mọi request ký đúng.
    @Test
    void F2_4a_ordersArePulledPageByPageThroughTheShopeeApi() {
        Instant checkpoint = micros(now().minus(Duration.ofMinutes(3)));
        ShopRow shop = connectForOrders(checkpoint);
        List<String> seeded = shopee.seedOrders(shopeeId(shop), 130,
                checkpoint.minus(Duration.ofMinutes(5)), now().minusSeconds(10));

        assertThat(runOnce(NORMAL)).isEqualTo(1);

        assertThat(topic.forShop(shop.shopId())).extracting(Published::channelOrderId)
                .containsExactlyInAnyOrderElementsOf(seeded);
        assertThat(shopee.requests(FakeShopeeServer.LIST_PATH)).hasSize(2);
        assertThat(shopee.requests(FakeShopeeServer.DETAIL_PATH)).hasSize(3);
        assertThat(db.cursor(shop.shopId()).checkpoint()).isAfter(checkpoint);
    }

    // Việc TOKEN đổi refresh token qua RefreshAccessToken; cặp lưu trong DB là cặp sàn vừa cấp.
    @Test
    void F2_2a_tokenIsRefreshedThroughTheShopeeApi() {
        ShopRow shop = connectForTokens(Duration.ofMinutes(10));
        long version = stored(shop).tokenVersion();

        assertThat(runOnce(NORMAL)).isEqualTo(1);

        assertThat(shopee.requests(FakeShopeeServer.REFRESH_PATH)).hasSize(1);
        TokenPair current = shopee.currentTokens(shopeeId(shop));
        assertThat(stored(shop).tokens()).isEqualTo(current);
        assertThat(stored(shop).tokenVersion()).isEqualTo(version + 1);
        assertThat(stored(shop).accessExpiresAt())
                .isAfter(now().plus(FakeShopeeServer.ACCESS_TTL).minus(Duration.ofMinutes(1)));
    }

    // Sàn từ chối refresh token ("Invalid refresh_token.") thì Shop mất kết nối (F2.2a).
    @Test
    void F2_2a_revokedAuthorizationDisconnectsTheShop() {
        ShopRow shop = connectForTokens(Duration.ofMinutes(10));
        shopee.revoke(shopeeId(shop));

        assertThat(runOnce(NORMAL)).isEqualTo(1);

        assertThat(db.shopStatus(shop.shopId())).isEqualTo(new ShopStatus("Disconnected", "Ủy quyền hết hạn"));
    }
}
