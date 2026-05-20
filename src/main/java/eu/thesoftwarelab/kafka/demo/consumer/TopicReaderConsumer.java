package eu.thesoftwarelab.kafka.demo.consumer;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

@Slf4j
@Component
public class TopicReaderConsumer {

    // New unique group IDs on every startup → always reads from the beginning (earliest)
    // public visibility required for SpEL expression in @KafkaListener groupId
    public static final String TOPIC_GROUP_ID = "topic-reader-" + UUID.randomUUID();
    public static final String DLQ_GROUP_ID   = "dlq-reader-"   + UUID.randomUUID();

    private final List<String> topicMessages = Collections.synchronizedList(new ArrayList<>());
    private final List<String> dlqMessages = Collections.synchronizedList(new ArrayList<>());

    @KafkaListener(
            topics = "${app.kafka.topic}",
            groupId = "#{T(eu.thesoftwarelab.kafka.demo.consumer.TopicReaderConsumer).TOPIC_GROUP_ID}",
            containerFactory = "earliestKafkaListenerContainerFactory"
    )
    public void readFromTopic(ConsumerRecord<String, String> record) {
        log.info("[TopicReader] topic=[{}] key=[{}] value=[{}] partition=[{}] offset=[{}]",
                record.topic(), record.key(), record.value(), record.partition(), record.offset());

        topicMessages.add("topic=" + record.topic()
                + " | key=" + record.key()
                + " | value=" + record.value()
                + " | partition=" + record.partition()
                + " | offset=" + record.offset());
    }

    @KafkaListener(
            topics = "${app.kafka.dlq-topic}",
            groupId = "#{T(eu.thesoftwarelab.kafka.demo.consumer.TopicReaderConsumer).DLQ_GROUP_ID}",
            containerFactory = "earliestKafkaListenerContainerFactory"
    )
    public void readFromDlq(ConsumerRecord<String, String> record) {
        log.info("[DLQReader] topic=[{}] key=[{}] value=[{}] partition=[{}] offset=[{}]",
                record.topic(), record.key(), record.value(), record.partition(), record.offset());

        dlqMessages.add("topic=" + record.topic()
                + " | key=" + record.key()
                + " | value=" + record.value()
                + " | partition=" + record.partition()
                + " | offset=" + record.offset());
    }

    public List<String> getTopicMessages() {
        return Collections.unmodifiableList(topicMessages);
    }

    public List<String> getDlqMessages() {
        return Collections.unmodifiableList(dlqMessages);
    }
}

