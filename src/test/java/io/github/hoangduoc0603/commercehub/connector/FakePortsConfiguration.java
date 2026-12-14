package io.github.hoangduoc0603.commercehub.connector;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;

// Sàn giả ở cổng ra cho test case 2 và case 4: thay adapter Shopee (HTTP) bằng bản trong JVM, đếm và chặn được từng
// lời gọi. @Primary: adapter Shopee và lớp bọc của case 7 (nếu có) vẫn là bean, nhưng app dùng sàn giả.
@TestConfiguration(proxyBeanMethods = false)
class FakePortsConfiguration {

    @Bean
    @Primary
    FakeMarketplace fakeMarketplace() {
        return new FakeMarketplace();
    }

    @Bean
    @Primary
    FakeMarketplaceAuth fakeMarketplaceAuth() {
        return new FakeMarketplaceAuth();
    }
}
