package eu.thesoftwarelab.kafka.demo.config;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.ProducerListener;

@Slf4j
@Configuration
public class KafkaProducerConfig {

    @Bean
    public ProducerListener<String, String> producerListener() {
        return new ProducerListener<>() {
            @Override
            public void onSuccess(ProducerRecord<String, String> record, RecordMetadata metadata) {
                log.info("[Producer] SUCCESS topic=[{}] key=[{}] partition=[{}] offset=[{}]",
                        record.topic(), record.key(), metadata.partition(), metadata.offset());
            }

            @Override
            public void onError(ProducerRecord<String, String> record, RecordMetadata metadata, Exception ex) {
                log.error("[Producer] ERROR topic=[{}] key=[{}] value=[{}] reason=[{}]",
                        record.topic(), record.key(), record.value(), ex.getMessage(), ex);
            }
        };
    }

    @Bean
    public KafkaTemplate<String, String> kafkaTemplate(ProducerFactory<String, String> producerFactory) {
        KafkaTemplate<String, String> template = new KafkaTemplate<>(producerFactory);
        template.setProducerListener(producerListener());
        return template;
    }
}

