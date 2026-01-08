package com.example.ConsumerOneTwo.Listner;

import com.example.ConsumerOneTwo.Model.OrderEvent;
import com.example.ConsumerOneTwo.config.KafkaConsumerConfig;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.*;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Component
@Slf4j
public class ConsumerListner {

    private final Set<String> processedOrderIds = ConcurrentHashMap.newKeySet();

    private final Set<String> crashedOnce = ConcurrentHashMap.newKeySet();


    /*the below code is the example for the Idempotency */

//    @KafkaListener(topics = KafkaConsumerConfig.TOPIC_NAME, groupId = KafkaConsumerConfig.GROUP_ID, containerFactory = "kafkaListenerContainerFactory")
//
//    @KafkaListener(groupId = KafkaConsumerConfig.GROUP_ID, topicPartitions = @TopicPartition(topic = KafkaConsumerConfig.TOPIC_NAME, partitions = {"2"}),containerFactory = "kafkaListenerContainerFactory")
//    public void ListenTopic(OrderEvent orderEvent, Acknowledgment acknowledgment){
//
//        String orderId = orderEvent.getOrderId();
//
//        log.info("Recieved order Number {} and name of the order {}", orderEvent.getOrderId(), orderEvent.getUserId());
//
//        if (!processedOrderIds.add(orderId)){
//            log.warn("Duplicate Ignored (business-id). orderId = {} ",orderId);
//
//            acknowledgment.acknowledge();
//
//            log.info("Ack Done for the duplicate OrderId");
//        }
//
//        log.info("Processsing for the First time (Busineess Lgic). Order Id = {}", orderId);
//
//        if ("biz-crash-1".equals(orderId)) {
//            log.error("Error Logged Bhaiiii");
//            throw new RuntimeException("Error Vachindi Ra Pumka chuskooooo : ) ");
//        }
//
//        acknowledgment.acknowledge();
//
//        log.info("ACK done (offset committed). orderId={}", orderId);
//
//    }


    /*The below code is the example for the RetryableTopic  */

    //Try 4 times → wait 2s between tries → use numbered retry topics → auto-create them → if DLT fails, crash loudly
    @RetryableTopic(attempts = "4" , backOff = @BackOff(delay = 2000), autoCreateTopics = "true", dltStrategy = DltStrategy.FAIL_ON_ERROR, topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE)
    @KafkaListener(topics = KafkaConsumerConfig.TOPIC_NAME, groupId = KafkaConsumerConfig.GROUP_ID, containerFactory = "kafkaListenerContainerFactory")
    public void consumer(OrderEvent event){

        //Annataion Meanings
        // attempts - how many attempts did it try
        //backoff - wait time 2seconds before ach retry attempt
        //autoCreateTopics - will create topic automatically here it created two topics automatically (orders.v1-retry, orders.v1.dlt)
        //dltStrategy - making sure that DLT Working
        //topicSuffixingStrategy - retry topics with the Suffix Value like orders.v1.retry-0,orders.v1.retry-1,orders.v1.retry-2 etc...


        log.info("Consume orderId ={} amount ={}", event.getOrderId(), event.getAmount());

        if (event.getAmount() >= 500){
            throw new RuntimeException("Simulated Failure for retry bahiii");
        }

        log.info("Successfully consumed the Event platform okay ?");
    }


    @DltHandler
    public void dlt(OrderEvent event){
        log.error("DLT Recieved the OrderId ={} and amount={}", event.getOrderId(), event.getAmount());
    }

}