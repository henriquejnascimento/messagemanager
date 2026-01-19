package com.henriquenascimento.messagemanager.message.consumer;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@EnableKafka
@Service
@Slf4j
public class KafkaConsumer {

    @KafkaListener(topics = "topic-test", groupId = "my-consumer-group")
    public void consumeMessage(ConsumerRecord<String, String> record) {
        try {
            String message = record.value();
            log.info("Message received: " + message);

        } catch (Exception e) {
            log.error("Error on consumer message");
            throw new RuntimeException(e);
        }

    }
}
