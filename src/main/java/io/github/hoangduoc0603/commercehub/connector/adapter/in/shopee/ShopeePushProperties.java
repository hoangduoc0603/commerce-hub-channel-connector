package io.github.hoangduoc0603.commercehub.connector.adapter.in.shopee;

import java.net.URI;

import org.springframework.boot.context.properties.ConfigurationProperties;

// Push (webhook) của Shopee (case 6). Partner key dùng chung với Open API (connector.shopee.partner-key).
@ConfigurationProperties("connector.shopee.push")
public record ShopeePushProperties(
        // Callback URL ĐÚNG như đã khai trên Shopee Open Platform Console: Shopee ký chuỗi "URL|body" bằng URL đó.
        // Không suy ra từ request: sau load balancer và Gateway, scheme, host, cổng mà service thấy khác URL công khai.
        URI callbackUrl) {
}
