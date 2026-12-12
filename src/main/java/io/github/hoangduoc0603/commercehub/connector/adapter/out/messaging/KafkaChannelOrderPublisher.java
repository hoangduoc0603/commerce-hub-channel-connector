package io.github.hoangduoc0603.commercehub.connector.adapter.out.messaging;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import io.github.hoangduoc0603.commercehub.connector.application.port.out.ChannelOrderPublisher;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.ChannelOrderSynced;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
class KafkaChannelOrderPublisher implements ChannelOrderPublisher {

    static final String TOPIC = "channel.orders";

    private final KafkaTemplate<String, ChannelOrderSynced> kafka;

    KafkaChannelOrderPublisher(KafkaTemplate<String, ChannelOrderSynced> kafka) {
        this.kafka = kafka;
    }

    // Gửi hết rồi mới chờ, để producer gom lô; chờ từng event thì mỗi event tốn một vòng mạng.
    // send() trả về khi event mới nằm trong bộ đệm của producer. Chỉ khi future xong mới biết broker đã ack.
    // join() không treo vô hạn: producer kết thúc mọi future trong delivery.timeout.ms (mặc định 2 phút).
    @Override
    public void publish(List<ChannelOrderSynced> events) {
        CompletableFuture<?>[] acks = events.stream()
                .map(event -> kafka.send(TOPIC, event.orderId().toString(), event))
                .toArray(CompletableFuture[]::new);
        CompletableFuture.allOf(acks).join();
    }
}
