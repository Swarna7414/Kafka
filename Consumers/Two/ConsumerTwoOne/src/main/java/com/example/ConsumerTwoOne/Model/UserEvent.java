package com.example.ConsumerTwoOne.Model;

import lombok.*;

@AllArgsConstructor
@NoArgsConstructor
@Setter
@Getter
@Builder
public class UserEvent {
    private String id;
    private String name;
    private Integer age;
}