package com.example.KafkaProducer.Controller;

import com.example.KafkaProducer.Model.UserEvent;
import com.example.KafkaProducer.Service.UserProducer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/user")
public class UserController {

    @Autowired
    private UserProducer userProducer;

    @PostMapping("/hit")
    public String send(@RequestBody UserEvent userEvent){
        userProducer.sendUser(userEvent);
        return "Done and Dusted";
    }

}
