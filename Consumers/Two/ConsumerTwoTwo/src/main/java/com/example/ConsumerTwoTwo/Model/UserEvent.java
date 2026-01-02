package com.example.ConsumerTwoTwo.Model;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@AllArgsConstructor
@NoArgsConstructor
@Getter
@Setter
public class UserEvent {
    private String id;
    private String name;
    private Integer age;
}
