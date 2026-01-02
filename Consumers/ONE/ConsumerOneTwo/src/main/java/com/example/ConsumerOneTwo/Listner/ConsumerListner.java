package com.example.ConsumerOneTwo.Listner;

import com.example.ConsumerOneTwo.Model.OrderEvent;
import com.example.ConsumerOneTwo.config.KafkaConsumerConfig;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class ConsumerListner {

//    @KafkaListener(topics = KafkaConsumerConfig.TOPIC_NAME, groupId = KafkaConsumerConfig.GROUP_ID, containerFactory = "kafkaListenerContainerFactory")

    @KafkaListener(groupId = KafkaConsumerConfig.GROUP_ID, topicPartitions = @TopicPartition(topic = KafkaConsumerConfig.TOPIC_NAME, partitions = {"2"}),containerFactory = "kafkaListenerContainerFactory")
    public void ListenTopic(OrderEvent orderEvent){
        log.info("hey this isthe OrderConsumer two : ");
        log.info("this is partatino 0");
        log.info("hey this is the ordername {}",orderEvent.getUserId());
    }

}