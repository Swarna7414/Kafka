package com.example.KafkaProducer.Model;

import lombok.*;

@AllArgsConstructor
@NoArgsConstructor
@Getter
@Setter
@Builder
public class UserEvent {
    private String id;
    private String name;
    private Integer age;
}