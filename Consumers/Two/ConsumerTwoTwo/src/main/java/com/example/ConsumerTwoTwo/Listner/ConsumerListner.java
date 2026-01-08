package com.example.ConsumerTwoTwo.Listner;

import com.example.ConsumerTwoTwo.Model.UserEvent;
import com.example.ConsumerTwoTwo.config.KafkaConsumerConfig;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;


@Slf4j
@Component
public class ConsumerListner {
    @KafkaListener(topics = KafkaConsumerConfig.TOPIC_NAME, groupId = KafkaConsumerConfig.GROUP_ID, containerFactory = "kafkaListenerContainerFactory")
    public void sendTopic(UserEvent event, Acknowledgment acknowledgment) throws Exception{

        log.info("This is a Consumer Listner");

        try{

            log.info("Second Consumer received age={} this Consumer", event.getAge());

            if (event.getAge() >= 22){
                throw new RuntimeException("Failed to Fetch");
            }

            acknowledgment.acknowledge();

            log.info("Event acknowledge");

        } catch (Exception e){
            log.error("Processing failed, offset NOT committed. Error = {} ",e.getMessage());
            throw e;
        }

    }

}