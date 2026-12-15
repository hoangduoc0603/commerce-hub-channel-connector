package io.github.hoangduoc0603.commercehub.connector;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;

import io.github.hoangduoc0603.commercehub.connector.application.port.in.SyncWorker;
import io.github.hoangduoc0603.commercehub.connector.application.port.in.WebhookWorker;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.context.TypeExcludeFilter;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;
import org.springframework.core.type.classreading.MetadataReader;
import org.springframework.core.type.classreading.MetadataReaderFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.kafka.KafkaContainer;

// Instance thứ hai của connector (case 8): một ApplicationContext riêng trong cùng JVM, như pod thứ hai. Dùng chung
// PostgreSQL, Kafka, Redis và sàn giả với context của test, nhưng MỌI bean khác là của riêng nó: bộ nhớ, breaker,
// retry budget, và bất cứ trạng thái nào chủ repo giữ trong JVM. Thứ gì đúng chỉ vì "cùng một bean" sẽ lộ ra ở đây.
final class SecondInstance implements AutoCloseable {

    static final String B = "instance-b";

    private final ConfigurableApplicationContext context;

    private SecondInstance(ConfigurableApplicationContext context) {
        this.context = context;
    }

    // Đọc kết nối từ context của test (instance A). Khởi động mất vài giây.
    static SecondInstance start(Environment first, KafkaContainer kafka, GenericContainer<?> redis,
                                FakeShopeeServer shopee) {
        Map<String, Object> properties = new LinkedHashMap<>();
        properties.put("spring.datasource.url", first.getRequiredProperty("spring.datasource.url"));
        properties.put("spring.datasource.username", first.getRequiredProperty("spring.datasource.username"));
        properties.put("spring.datasource.password", first.getRequiredProperty("spring.datasource.password"));
        // A đã migrate.
        properties.put("spring.flyway.enabled", false);
        properties.put("spring.kafka.bootstrap-servers", kafka.getBootstrapServers());
        properties.put("spring.data.redis.host", redis.getHost());
        properties.put("spring.data.redis.port", redis.getMappedPort(TestcontainersConfiguration.REDIS_PORT));
        properties.put("connector.shopee.base-url", shopee.baseUrl().toString());
        properties.put("connector.shopee.partner-id", FakeShopeeServer.PARTNER_ID);
        properties.put("connector.shopee.partner-key", FakeShopeeServer.PARTNER_KEY);
        properties.put("connector.sync.instance-id", B);
        properties.put("management.server.port", 0);
        properties.put("spring.datasource.hikari.pool-name", "channel-connector-b");
        ConfigurableApplicationContext context = new SpringApplicationBuilder(ChannelConnectorApplication.class)
                // Không cần endpoint webhook: test gửi push vào instance A, inbox nằm chung trong PostgreSQL.
                .web(WebApplicationType.NONE)
                // Component scan của @SpringBootApplication thấy cả @TestConfiguration trong thư mục test (Boot chỉ
                // loại chúng trong context do spring-boot-test dựng): loại ra, không thì B tự dựng container riêng.
                .initializers(ctx -> ctx.getBeanFactory()
                        .registerSingleton("excludeTestConfiguration", new ExcludeTestConfiguration()))
                // Tham số dòng lệnh, không properties() của builder: đó chỉ là giá trị mặc định, thua
                // config/application.yaml của test (spring.flyway.enabled: true).
                .run(properties.entrySet().stream().map(e -> "--" + e.getKey() + "=" + e.getValue())
                        .toArray(String[]::new));
        return new SecondInstance(context);
    }

    SyncWorker syncWorker() {
        return context.getBean(SyncWorker.class);
    }

    WebhookWorker webhookWorker() {
        return context.getBean(WebhookWorker.class);
    }

    @Override
    public void close() {
        context.close();
    }

    private static final class ExcludeTestConfiguration extends TypeExcludeFilter {

        @Override
        public boolean match(MetadataReader reader, MetadataReaderFactory factory) throws IOException {
            return reader.getAnnotationMetadata().hasAnnotation(TestConfiguration.class.getName());
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof ExcludeTestConfiguration;
        }

        @Override
        public int hashCode() {
            return ExcludeTestConfiguration.class.hashCode();
        }
    }
}
