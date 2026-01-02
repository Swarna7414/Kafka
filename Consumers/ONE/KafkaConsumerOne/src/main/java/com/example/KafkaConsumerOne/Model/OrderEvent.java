package com.example.KafkaConsumerOne.Model;

import lombok.*;

@AllArgsConstructor
@NoArgsConstructor
@Setter
@Getter
@Builder
public class OrderEvent {
    private String orderId;
    private String userId;
    private double amount;
    private long createdAt;
}