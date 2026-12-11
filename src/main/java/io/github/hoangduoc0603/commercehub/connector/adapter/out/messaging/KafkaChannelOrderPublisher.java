package io.github.hoangduoc0603.commercehub.connector.adapter.out.messaging;

import java.util.List;

import io.github.hoangduoc0603.commercehub.connector.application.port.out.ChannelOrderPublisher;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.ChannelOrderSynced;
import org.springframework.stereotype.Component;

// ◀── PHẦN LÕI case 2, chủ repo viết: gửi lên topic channel.orders (key orderId) và chỉ trả về khi mọi event đã được
// ack. KafkaTemplate<String, ChannelOrderSynced> đã cấu hình sẵn ở application.yaml (acks=all, idempotence, JSON
// không type header).
@Component
class KafkaChannelOrderPublisher implements ChannelOrderPublisher {

    @Override
    public void publish(List<ChannelOrderSynced> events) {
        throw new UnsupportedOperationException("case 2: not implemented yet");
    }
}
