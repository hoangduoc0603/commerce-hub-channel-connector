package io.github.hoangduoc0603.commercehub.connector.application;

import java.time.Clock;

import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceAuth;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.ShopAuthorizationRepository;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.ShopRepository;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
class TokenConfiguration {

    // Một bản cho cả tiến trình: tầng gộp trong JVM chỉ có tác dụng khi mọi nơi gọi dùng chung một map.
    @Bean
    SingleFlightTokenRefresher tokenRefresher(ShopRepository shops, ShopAuthorizationRepository authorizations,
                                              MarketplaceAuth marketplace, TokenProperties properties,
                                              SyncProperties syncProperties, Clock clock) {
        return new SingleFlightTokenRefresher(shops, authorizations, marketplace, properties,
                syncProperties.instanceId(), clock);
    }
}
