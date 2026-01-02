package com.example.KafkaProducer.Service;

import com.example.KafkaProducer.Config.KafkaProducerConfig;
import com.example.KafkaProducer.Model.OrderEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class OrderProducer {


    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void send(OrderEvent event){
        kafkaTemplate.send(KafkaProducerConfig.ORDERS_TOPIC, 2,event.getOrderId(),event);
    }

}