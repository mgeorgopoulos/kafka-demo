package eu.thesoftwarelab.kafka.demo.controller;

import eu.thesoftwarelab.kafka.demo.consumer.MessageConsumer;
import eu.thesoftwarelab.kafka.demo.producer.MessageProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/messages")
@RequiredArgsConstructor
public class MessageController {

    private final MessageProducer messageProducer;

    /**
     * Publish a message to the demo topic.
     * POST /api/messages
     * Body: { "message": "hello world" }
     *
     * Tip: send a message containing "error" to trigger the DLQ flow.
     */
    @PostMapping
    public ResponseEntity<Map<String, String>> publish(@RequestBody Map<String, String> body) {
        String message = body.getOrDefault("message", "");
        String key = UUID.randomUUID().toString();
        messageProducer.sendMessage(key, message);
        return ResponseEntity.accepted().body(Map.of(
                "status", "accepted",
                "key", key,
                "message", message
        ));
    }

}

