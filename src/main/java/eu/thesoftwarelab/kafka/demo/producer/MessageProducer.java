package eu.thesoftwarelab.kafka.demo.producer;

import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class MessageProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ProducerFactory<String, String> producerFactory;

    @Value("${app.kafka.topic}")
    private String topic;

    @PostConstruct
    public void logProducerConfig() {
        var props = producerFactory.getConfigurationProperties();
        log.info("=== Kafka Producer Config ===");
        log.info("enable.idempotence = {}", props.getOrDefault(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,
                props.get("enable.idempotence")));
        log.info("acks                = {}", props.get(ProducerConfig.ACKS_CONFIG));
        log.info("retries             = {}", props.get(ProducerConfig.RETRIES_CONFIG));
        log.info("max.in.flight       = {}", props.get(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION));
        log.info("==============================");
    }

    public void sendMessage(String key, String message) {
        kafkaTemplate.send(topic, key, message)
                .whenComplete((result, ex) -> {
                    if (ex == null) {
                        var metadata = result.getRecordMetadata();
                        log.info("[Producer] Sent key=[{}] topic=[{}] partition=[{}] offset=[{}]",
                                key, metadata.topic(), metadata.partition(), metadata.offset());
                        logProducerIdMetric();
                    }
                });
    }

    private void logProducerIdMetric() {
        var metrics = kafkaTemplate.metrics();

        // In Kafka 4.x, producer-id metric was removed.
        // Idempotence is confirmed by the presence of txn-* metrics,
        // which only exist when enable.idempotence=true.
        boolean hasIdempotenceMetrics = metrics.keySet().stream()
                .anyMatch(k -> k.name().startsWith("txn-"));

        if (hasIdempotenceMetrics) {
            log.info("[Idempotence] ✅ ACTIVE — txn-* metrics detected (only present when enable.idempotence=true)");
        } else {
            log.warn("[Idempotence] ❌ NOT ACTIVE — no txn-* metrics found");
        }
    }
}

