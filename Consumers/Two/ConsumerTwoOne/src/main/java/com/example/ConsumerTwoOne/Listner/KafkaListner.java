package com.example.ConsumerTwoOne.Listner;

import com.example.ConsumerTwoOne.Model.UserEvent;
import com.example.ConsumerTwoOne.config.KafkaConsumerConfig;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class KafkaListner {

    @KafkaListener(topics = KafkaConsumerConfig.TOPIC_NAME, groupId = KafkaConsumerConfig.GROUP_ID, containerFactory = "kafkaListenerContainerFactory")
    public void ListenKafkaTopic(UserEvent event, Acknowledgment acknowledgment) throws Exception {

        try{

            log.info("Second Consumer received age={}", event.getAge());

            if (event.getAge() >= 22){
                throw new Exception("Simulated processing failure for age=22");
            }

            acknowledgment.acknowledge();
            log.info("Offset committed (manual ack)");
        } catch (Exception e) {

            log.error("Processing failed, offset NOT committed. Error = {} ",event.getAge());
            throw e;
        }

    }

}