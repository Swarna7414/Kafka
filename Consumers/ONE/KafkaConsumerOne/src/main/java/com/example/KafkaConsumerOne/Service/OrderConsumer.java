package com.example.KafkaConsumerOne.Service;

import com.example.KafkaConsumerOne.Model.OrderEvent;
import com.example.KafkaConsumerOne.config.KafkaConsumerConfig;
import lombok.extern.slf4j.Slf4j;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class OrderConsumer {

//    @KafkaListener(topics = KafkaConsumerConfig.TOPIC_NAME, groupId = KafkaConsumerConfig.GROUP_ID,containerFactory = "kafkaListenerContainerFactory")

    @KafkaListener(groupId = KafkaConsumerConfig.GROUP_ID, topicPartitions = @TopicPartition(topic = KafkaConsumerConfig.TOPIC_NAME, partitions = {"0"}), containerFactory = "kafkaListenerContainerFactory")
    public void consume(OrderEvent event){
        log.info("this is the First service {}",event.getUserId());
        log.info("this is the first Service {}",event.getAmount());
    }


}