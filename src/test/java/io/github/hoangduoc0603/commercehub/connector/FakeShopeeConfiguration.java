package io.github.hoangduoc0603.commercehub.connector;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.DynamicPropertyRegistrar;

// Case 7: app dùng adapter Shopee thật (HTTP), trỏ vào FakeShopeeServer. Không có sàn giả ở cổng.
@TestConfiguration(proxyBeanMethods = false)
class FakeShopeeConfiguration {

    @Bean(destroyMethod = "close")
    FakeShopeeServer fakeShopeeServer() {
        return new FakeShopeeServer();
    }

    @Bean
    DynamicPropertyRegistrar shopeeProperties(FakeShopeeServer server) {
        return registry -> {
            registry.add("connector.shopee.base-url", () -> server.baseUrl().toString());
            registry.add("connector.shopee.partner-id", () -> FakeShopeeServer.PARTNER_ID);
            registry.add("connector.shopee.partner-key", () -> FakeShopeeServer.PARTNER_KEY);
        };
    }
}
