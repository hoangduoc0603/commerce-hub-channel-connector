package io.github.hoangduoc0603.commercehub.connector;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.IntStream;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

// Đọc channel.orders như service order sẽ đọc: JSON phẳng, không type header. Không dùng bean Kafka của app: test đứng
// ngoài. Đọc từ đầu tới end offset tại lúc gọi; publisher chỉ trả về sau ack, nên mọi event đã gửi xong đều thấy.
final class OrderTopicReader {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    private final String bootstrapServers;

    OrderTopicReader(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    record Published(String key, UUID orderId, UUID shopId, UUID workspaceId, String channelOrderId,
                     String channelStatus, @Nullable String status, Instant channelUpdateTime, String syncSource,
                     boolean hasTypeHeader) {
    }

    List<Published> forShop(UUID shopId) {
        return all().stream().filter(p -> p.shopId().equals(shopId)).toList();
    }

    List<Published> all() {
        try (var consumer = new KafkaConsumer<>(Map.<String, Object>of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false),
                new StringDeserializer(), new StringDeserializer())) {
            List<TopicPartition> partitions = IntStream.range(0, TestcontainersConfiguration.PARTITIONS)
                    .mapToObj(p -> new TopicPartition(TestcontainersConfiguration.ORDERS_TOPIC, p))
                    .toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            List<Published> result = new ArrayList<>();
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (partitions.stream().anyMatch(p -> consumer.position(p) < end.get(p))) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Could not read channel.orders to its end offsets within 20 s");
                }
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    JsonNode json = JSON.readTree(record.value());
                    result.add(new Published(
                            record.key(),
                            UUID.fromString(json.path("orderId").asString()),
                            UUID.fromString(json.path("shopId").asString()),
                            UUID.fromString(json.path("workspaceId").asString()),
                            json.path("channelOrderId").asString(),
                            json.path("channelStatus").asString(),
                            json.path("status").isNull() ? null : json.path("status").asString(),
                            Instant.parse(json.path("channelUpdateTime").asString()),
                            json.path("syncSource").asString(),
                            record.headers().lastHeader("__TypeId__") != null));
                }
            }
            return result;
        }
    }
}
