package io.github.hoangduoc0603.commercehub.connector.adapter.out.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import io.github.hoangduoc0603.commercehub.connector.application.port.out.ChannelOrderSynced;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.errors.NotEnoughReplicasException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.mock.MockProducerFactory;

// Cổng ChannelOrderPublisher hứa: trả về nghĩa là broker đã ack mọi event. Broker thật ack quá nhanh để phân biệt
// "đã chờ ack" với "gửi rồi bỏ đó", nên dùng MockProducer của Kafka: test quyết định lúc nào có ack.
class KafkaChannelOrderPublisherTests {

    private final MockProducer<String, ChannelOrderSynced> producer =
            new MockProducer<>(false, null, new StringSerializer(), (topic, event) -> new byte[0]);
    private final KafkaChannelOrderPublisher publisher =
            new KafkaChannelOrderPublisher(new KafkaTemplate<>(new MockProducerFactory<>(() -> producer)));

    @Test
    void F2_4a_publishReturnsOnlyAfterEveryEventIsAcked() {
        var publishing = CompletableFuture.runAsync(() -> publisher.publish(List.of(event("a"), event("b"))));
        await().until(() -> producer.history().size() == 2);

        producer.completeNext();
        await().during(Duration.ofMillis(300)).atMost(Duration.ofSeconds(2)).until(() -> !publishing.isDone());

        producer.completeNext();
        assertThat(publishing).succeedsWithin(Duration.ofSeconds(5));
    }

    @Test
    void F2_4a_publishFailsWhenAnyEventIsNotAcked() {
        var publishing = CompletableFuture.runAsync(() -> publisher.publish(List.of(event("a"), event("b"))));
        await().until(() -> producer.history().size() == 2);

        producer.completeNext();
        producer.errorNext(new NotEnoughReplicasException("simulated"));

        assertThatThrownBy(publishing::join).isInstanceOf(CompletionException.class)
                .hasRootCauseInstanceOf(NotEnoughReplicasException.class);
    }

    private static ChannelOrderSynced event(String channelOrderId) {
        Instant at = Instant.parse("2026-12-11T00:00:00Z");
        return new ChannelOrderSynced(UUID.randomUUID(), at, UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                "SHOPEE", channelOrderId, "READY_TO_SHIP", "ReadyToShip", false, at, at, ChannelOrderSynced.POLL,
                false, 0, "VND", null, List.of());
    }
}
