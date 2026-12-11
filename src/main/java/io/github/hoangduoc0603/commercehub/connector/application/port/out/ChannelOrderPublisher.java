package io.github.hoangduoc0603.commercehub.connector.application.port.out;

import java.util.List;

// Gửi ChannelOrderSynced lên Kafka (topic channel.orders, key orderId).
public interface ChannelOrderPublisher {

    // Trả về bình thường chỉ khi MỌI event đã được broker ack (acks=all). Ném exception nếu có event chưa chắc đã ghi.
    void publish(List<ChannelOrderSynced> events);
}
