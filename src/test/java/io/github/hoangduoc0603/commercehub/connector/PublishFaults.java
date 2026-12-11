package io.github.hoangduoc0603.commercehub.connector;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.hoangduoc0603.commercehub.connector.application.port.out.ChannelOrderPublisher;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.ChannelOrderSynced;
import org.springframework.kafka.KafkaException;

// Giả lập Kafka lỗi: sau khi đã gửi thành công `limit` event, lần gọi publish kế tiếp ném lỗi (không gửi gì trong lần
// đó). Như broker mất leader giữa cửa sổ: các trang trước đã ack, trang này thì không.
final class PublishFaults {

    private static final int OFF = Integer.MAX_VALUE;

    private final AtomicInteger limit = new AtomicInteger(OFF);
    private final AtomicInteger published = new AtomicInteger();
    private final AtomicInteger failures = new AtomicInteger();

    void failAfter(int events) {
        published.set(0);
        limit.set(events);
    }

    void reset() {
        limit.set(OFF);
        published.set(0);
        failures.set(0);
    }

    int failures() {
        return failures.get();
    }

    record FaultyPublisher(ChannelOrderPublisher delegate, PublishFaults faults) implements ChannelOrderPublisher {

        @Override
        public void publish(List<ChannelOrderSynced> events) {
            if (faults.published.get() + events.size() > faults.limit.get()) {
                faults.failures.incrementAndGet();
                throw new KafkaException("Simulated broker failure (PublishFaults)");
            }
            delegate.publish(events);
            faults.published.addAndGet(events.size());
        }
    }
}
