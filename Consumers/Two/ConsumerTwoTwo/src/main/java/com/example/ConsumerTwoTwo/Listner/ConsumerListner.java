package com.example.ConsumerTwoTwo.Listner;


import com.example.ConsumerTwoTwo.Model.UserEvent;
import com.example.ConsumerTwoTwo.config.KafkaConsumerConfig;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class ConsumerListner {
    @KafkaListener(topics = KafkaConsumerConfig.TOPIC_NAME, groupId = KafkaConsumerConfig.GROUP_ID, containerFactory = "kafkaListenerContainerFactory")
    public void sendTopic(UserEvent event){
        log.info("this is the Second Event");
        log.info("this is the Second Event {} ",event.getAge());
    }
}
