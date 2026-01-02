package com.example.ConsumerTwoOne.Listner;

import com.example.ConsumerTwoOne.Model.UserEvent;
import com.example.ConsumerTwoOne.config.KafkaConsumerConfig;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class KafkaListner {

    @KafkaListener(topics = KafkaConsumerConfig.TOPIC_NAME, groupId = KafkaConsumerConfig.GROUP_ID, containerFactory = "kafkaListenerContainerFactory")
    public void ListenKafkaTopic(UserEvent event){
        log.info("this ist the Consumer two one {} ",event.getAge());
        log.info("this is the consumer two one {} ", event.getName());
    }

}
