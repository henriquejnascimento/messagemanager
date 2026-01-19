package com.henriquenascimento.messagemanager.message.producer;

import lombok.RequiredArgsConstructor;
import lombok.extern.log4j.Log4j2;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
@Log4j2
@RequiredArgsConstructor
public class KafkaProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public String sendMessage(String topicName, String message) {
        log.info("Sending message to topic: {} and with message: {}", topicName, message);
        CompletableFuture<SendResult<String, String>> future = kafkaTemplate.send(topicName, message);

        future.thenAccept(result -> {
            log.info("Message sent successfully: " + result.getRecordMetadata().toString());
        });

        future.exceptionally(ex -> {
            log.error("Failed to send message: " + ex.getMessage());
            return null;
        });

        future.thenRun(() -> {
            log.info("Processing finished.");
        });

        return "Message " + (future.isCompletedExceptionally() ? "not sent" : "sent successfully");
    }

}