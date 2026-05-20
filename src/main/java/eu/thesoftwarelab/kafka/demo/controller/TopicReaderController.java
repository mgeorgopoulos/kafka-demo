package eu.thesoftwarelab.kafka.demo.controller;

import eu.thesoftwarelab.kafka.demo.consumer.TopicReaderConsumer;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/reader")
@RequiredArgsConstructor
public class TopicReaderController {

    private final TopicReaderConsumer topicReaderConsumer;

    /**
     * Returns all messages read from the main topic.
     * GET /api/reader/topic
     */
    @GetMapping("/topic")
    public ResponseEntity<List<String>> getTopicMessages() {
        return ResponseEntity.ok(topicReaderConsumer.getTopicMessages());
    }

    /**
     * Returns all messages read from the dead letter queue.
     * GET /api/reader/dlq
     */
    @GetMapping("/dlq")
    public ResponseEntity<List<String>> getDlqMessages() {
        return ResponseEntity.ok(topicReaderConsumer.getDlqMessages());
    }
}

