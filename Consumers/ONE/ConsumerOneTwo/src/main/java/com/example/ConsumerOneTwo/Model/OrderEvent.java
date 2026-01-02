package com.example.ConsumerOneTwo.Model;

import lombok.*;

@AllArgsConstructor
@Getter
@Setter
@NoArgsConstructor
@Builder
public class OrderEvent {
    private String orderId;
    private String userId;
    private double amount;
    private long createdAt;
}