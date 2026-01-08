package com.example.ConsumerTwoTwo.Listner;

import com.example.ConsumerTwoTwo.Model.UserEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class UserDltListner {

    @KafkaListener(topics = "Users.v1.DLT", groupId = "Users-DLT-Group", containerFactory = "dltKafkaListenerContainerFactory")
    public void listenDlt(UserEvent event) {
        log.info("This is From the DLT TOPIC");
        log.error("DLT RECEIVED: id={}, name={}, age={}", event.getId(), event.getName(), event.getAge());
    }

}