package foodcards.adapter.service.metrics;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.kafka.KafkaClientMetrics;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.producer.Producer;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Регистрирует метрики Kafka producer/consumer в Micrometer.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class KafkaClientMetricsBinder {

    private final MeterRegistry meterRegistry;
    private final List<KafkaClientMetrics> binders = new CopyOnWriteArrayList<>();

    public <K, V> Producer<K, V> bindProducer(Producer<K, V> producer) {
        return bind(new KafkaClientMetrics(producer), producer);
    }

    public <K, V> Consumer<K, V> bindConsumer(Consumer<K, V> consumer) {
        return bind(new KafkaClientMetrics(consumer), consumer);
    }

    private <T> T bind(KafkaClientMetrics metrics, T client) {
        metrics.bindTo(meterRegistry);
        binders.add(metrics);
        log.info("Kafka client metrics bound: {}", client.getClass().getSimpleName());
        return client;
    }

    @PreDestroy
    public void close() {
        for (KafkaClientMetrics metrics : binders) {
            try {
                metrics.close();
            } catch (Exception e) {
                log.debug("Failed to close kafka client metrics", e);
            }
        }
        binders.clear();
    }
}
