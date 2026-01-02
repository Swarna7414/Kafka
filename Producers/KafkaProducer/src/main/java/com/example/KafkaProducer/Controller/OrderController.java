package com.example.KafkaProducer.Controller;

import com.example.KafkaProducer.Model.OrderEvent;
import com.example.KafkaProducer.Service.OrderProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequiredArgsConstructor
@RequestMapping("/order")
public class OrderController {

    @Autowired
    private final OrderProducer orderProducer;

    @PostMapping("/hit")
    public String createOrder(@RequestBody OrderEvent orderEvent){
        if (orderEvent.getCreatedAt() == 0){
            orderEvent.setCreatedAt(System.currentTimeMillis());
        }
        orderProducer.send(orderEvent);
        return "order send ra puma";
    }
}