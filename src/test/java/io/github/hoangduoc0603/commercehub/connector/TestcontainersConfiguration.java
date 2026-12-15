package io.github.hoangduoc0603.commercehub.connector;

import java.util.List;
import java.util.Map;

import io.github.hoangduoc0603.commercehub.connector.application.port.out.ChannelOrderPublisher;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.DynamicPropertyRegistrar;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.MountableFile;

// Chép mẫu order (lý do từng dòng ghi ở workspace): PostgreSQL + PgBouncer transaction như pg-main trên lab, Kafka như
// cụm main. Runtime đi qua PgBouncer bằng channel_connector_app; Flyway nối thẳng postgres bằng _migrator.
// Thêm cho case 2: lớp bọc bơm lỗi quanh publisher của app. Sàn giả ở cổng (case 2, 4) nằm ở FakePortsConfiguration;
// sàn giả HTTP (case 7) ở FakeShopeeConfiguration. Redis cho rate limiter từ case 8.
@TestConfiguration(proxyBeanMethods = false)
class TestcontainersConfiguration {

    static final String POSTGRES_IMAGE = "postgres:18.7";
    static final String PGBOUNCER_IMAGE =
            "ghcr.io/cloudnative-pg/pgbouncer:1.25.2-202609221033-trixie@sha256:b15c428057d1ffbc19fb70496911a5f1a47066dcc1315bf794f4e85ade29e2e5";
    static final int PGBOUNCER_PORT = 6432;
    static final String KAFKA_IMAGE = "apache/kafka:4.3.2";
    // Case 8: rate limiter dùng chung giữa các instance.
    static final String REDIS_IMAGE = "redis:7.4-alpine";
    static final int REDIS_PORT = 6379;

    static final String ORDERS_TOPIC = "channel.orders";
    static final int PARTITIONS = 3;

    @Bean
    Network network() {
        return Network.newNetwork();
    }

    @Bean
    PostgreSQLContainer postgres(Network network) {
        return new PostgreSQLContainer(POSTGRES_IMAGE)
                .withNetwork(network)
                .withNetworkAliases("postgres")
                .withDatabaseName("channel_connector")
                .withInitScript("testcontainers/channel-connector-roles.sql");
    }

    @Bean
    GenericContainer<?> pgbouncer(Network network, PostgreSQLContainer postgres) {
        return new GenericContainer<>(PGBOUNCER_IMAGE)
                .withNetwork(network)
                .dependsOn(postgres)
                .withCopyFileToContainer(
                        MountableFile.forClasspathResource("testcontainers/pgbouncer.ini", 0644),
                        "/etc/pgbouncer/pgbouncer.ini")
                .withCopyFileToContainer(
                        MountableFile.forClasspathResource("testcontainers/userlist.txt", 0644),
                        "/etc/pgbouncer/userlist.txt")
                .withExposedPorts(PGBOUNCER_PORT);
    }

    @Bean
    @ServiceConnection
    KafkaContainer kafka() {
        KafkaContainer kafka = new KafkaContainer(KAFKA_IMAGE).withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");
        kafka.start();
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(ORDERS_TOPIC, PARTITIONS, (short) 1))).all().get();
        } catch (Exception e) {
            throw new IllegalStateException("Could not create topics", e);
        }
        return kafka;
    }

    // GenericContainer không cho Boot biết image là gì: name = "redis" để có DataRedisConnectionDetails.
    @Bean
    @ServiceConnection(name = "redis")
    GenericContainer<?> redis() {
        return new GenericContainer<>(REDIS_IMAGE).withExposedPorts(REDIS_PORT);
    }

    @Bean
    DynamicPropertyRegistrar databaseProperties(PostgreSQLContainer postgres, GenericContainer<?> pgbouncer) {
        return registry -> {
            registry.add("spring.datasource.url", () -> "jdbc:postgresql://%s:%d/channel_connector"
                    .formatted(pgbouncer.getHost(), pgbouncer.getMappedPort(PGBOUNCER_PORT)));
            registry.add("spring.datasource.username", () -> "channel_connector_app");
            registry.add("spring.datasource.password", () -> "channel_connector_app_test");
            registry.add("spring.flyway.url", postgres::getJdbcUrl);
            registry.add("spring.flyway.user", () -> "channel_connector_migrator");
            registry.add("spring.flyway.password", () -> "channel_connector_migrator_test");
        };
    }

    // Cửa sổ nhìn vào DB cho test: superuser nối thẳng postgres, bỏ qua RLS. Dựng dữ liệu (như luồng kết nối Shop sẽ
    // làm), đọc kết quả, giữ khóa. Mọi lần ghi của app vẫn đi qua channel_connector_app + PgBouncer + RLS.
    @Bean
    ConnectorDb connectorDb(PostgreSQLContainer postgres) {
        return new ConnectorDb(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    }

    @Bean
    OrderTopicReader orderTopicReader(KafkaContainer kafka) {
        return new OrderTopicReader(kafka.getBootstrapServers());
    }

    @Bean
    PublishFaults publishFaults() {
        return new PublishFaults();
    }

    // Bọc publisher của app, dù chủ repo đặt tên lớp là gì, để test giả lập Kafka lỗi giữa cửa sổ. static: post
    // processor phải tạo trước các bean khác.
    @Bean
    static BeanPostProcessor faultyPublisherWrapper(ObjectProvider<PublishFaults> faults) {
        return new BeanPostProcessor() {
            @Override
            public Object postProcessAfterInitialization(Object bean, String beanName) {
                return bean instanceof ChannelOrderPublisher publisher
                        ? new PublishFaults.FaultyPublisher(publisher, faults.getObject())
                        : bean;
            }
        };
    }
}
