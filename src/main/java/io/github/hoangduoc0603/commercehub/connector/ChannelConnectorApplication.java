package io.github.hoangduoc0603.commercehub.connector;

import java.time.Clock;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@ConfigurationPropertiesScan
@EnableScheduling
public class ChannelConnectorApplication {

    public static void main(String[] args) {
        SpringApplication.run(ChannelConnectorApplication.class, args);
    }

    // Đồng hồ của connector (checkpoint là time_to theo đồng hồ này, ADR-0015). Bean để test thay được nếu cần.
    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }
}
