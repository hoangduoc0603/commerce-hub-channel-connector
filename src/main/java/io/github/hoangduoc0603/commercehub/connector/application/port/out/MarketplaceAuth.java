package io.github.hoangduoc0603.commercehub.connector.application.port.out;

import io.github.hoangduoc0603.commercehub.connector.domain.Shop;
import io.github.hoangduoc0603.commercehub.connector.domain.TokenGrant;

// Cổng ra tới API ủy quyền của sàn. Adapter Shopee (gọi marketplace-sim) làm sau; test dùng FakeMarketplaceAuth.
public interface MarketplaceAuth {

    // Đổi refresh token lấy cặp token mới. Shopee XOAY VÒNG: refresh token vừa dùng mất hiệu lực ngay, nên gọi hai lần
    // với cùng một refresh token thì lần sau bị từ chối (BR-10, SRS 8.2, SIM-05, AS-12).
    // Ném RefreshTokenRejectedException khi sàn từ chối refresh token (lỗi vĩnh viễn), MarketplaceUnavailableException
    // khi lỗi tạm thời (timeout, 5xx, 429). Timeout không cho biết sàn đã xoay vòng hay chưa.
    TokenGrant refresh(Shop shop, String refreshToken);
}
