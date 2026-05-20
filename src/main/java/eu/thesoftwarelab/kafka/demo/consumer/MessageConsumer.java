package eu.thesoftwarelab.kafka.demo.consumer;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class MessageConsumer {

    @RetryableTopic(
            attempts = "3",
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
            dltTopicSuffix = ".DLT"
    )
    @KafkaListener(topics = "${app.kafka.topic}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(ConsumerRecord<String, String> record) {
        log.info("Received message: key=[{}] value=[{}] partition=[{}] offset=[{}]",
                record.key(), record.value(), record.partition(), record.offset());

        // Simulate error for messages containing "error"
        if (record.value() != null && record.value().toLowerCase().contains("error")) {
            log.warn("Simulating processing error for message: {}", record.value());
            throw new RuntimeException("Simulated processing error for: " + record.value());
        }
    }

    @DltHandler
    public void handleDlt(ConsumerRecord<String, String> record) {
        log.error("DLT received: key=[{}] value=[{}]", record.key(), record.value());
    }

}

