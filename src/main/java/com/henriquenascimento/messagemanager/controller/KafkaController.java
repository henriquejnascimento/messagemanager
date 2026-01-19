package com.henriquenascimento.messagemanager.controller;

import com.henriquenascimento.messagemanager.dto.KafkaMessage;
import com.henriquenascimento.messagemanager.message.producer.KafkaProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/kafka")
@RequiredArgsConstructor
public class KafkaController {

    private final KafkaProducer kafkaProducer;

    @PostMapping("/send")
    public String sendMessageToKafka(@RequestBody KafkaMessage kafkaMessage) {
        return kafkaProducer.sendMessage(kafkaMessage.getTopic(), kafkaMessage.getMessage());
    }

}
