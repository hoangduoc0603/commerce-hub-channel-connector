package io.github.hoangduoc0603.commercehub.connector.adapter.out.shopee;

import java.net.URI;

import org.springframework.boot.context.properties.ConfigurationProperties;

// Khóa ứng dụng Shopee (partner). SIM-01: adapter chạy với sàn thật chỉ bằng cách đổi base URL và khóa.
@ConfigurationProperties("connector.shopee")
public record ShopeeProperties(
        // Host của Open API, ví dụ https://partner.shopeemobile.com hoặc marketplace-sim.
        URI baseUrl,
        long partnerId,
        String partnerKey) {

    // Partner key là bí mật: ký được request cho mọi Shop đã ủy quyền.
    @Override
    public String toString() {
        return "ShopeeProperties[baseUrl=" + baseUrl + ", partnerId=" + partnerId + ", partnerKey=redacted]";
    }
}
