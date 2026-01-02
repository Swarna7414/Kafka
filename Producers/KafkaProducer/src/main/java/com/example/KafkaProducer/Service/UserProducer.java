package com.example.KafkaProducer.Service;

import com.example.KafkaProducer.Config.KafkaProducerConfig;
import com.example.KafkaProducer.Model.UserEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class UserProducer {

    private static final String TOPIC_NAME = "Users.v1";


    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void sendUser(UserEvent event){

//        kafkaTemplate.send(TOPIC_NAME, event.getId(), event);
        kafkaTemplate.send(TOPIC_NAME, 2, event.getId(),event);
    }
}