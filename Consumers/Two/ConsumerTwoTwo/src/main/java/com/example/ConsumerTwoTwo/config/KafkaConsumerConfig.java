package com.example.ConsumerTwoTwo.config;

import com.example.ConsumerTwoTwo.Model.*;
import com.example.ConsumerTwoTwo.Model.UserEvent;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConsumerConfig {

//    Declaring Topic Name as well as GroupId
    public static final String TOPIC_NAME = "Users.v1";
    public static final String GROUP_ID = "Users-Group-v1";


    @Bean
    public ConsumerFactory<String, UserEvent> consumerFactory() {
        //This is consumerFactory like configuring the properties for the Consumer Kafka like where the Kafka server is Running and GroupId and Deserializing Packages
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        props.put(JacksonJsonDeserializer.USE_TYPE_INFO_HEADERS,false);
        props.put(JacksonJsonDeserializer.TRUSTED_PACKAGES, "*");


        JacksonJsonDeserializer<UserEvent> jsonDeserializer = new JacksonJsonDeserializer<>(UserEvent.class);

        return new DefaultKafkaConsumerFactory<>(
                props,
                new StringDeserializer(),
                new ErrorHandlingDeserializer<>(jsonDeserializer)
        );
    }

    //Injecting the properties to the Kafkalistner

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, UserEvent> kafkaListenerContainerFactory(DefaultErrorHandler kafkaErrorHandler) {


        ConcurrentKafkaListenerContainerFactory<String, UserEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(consumerFactory());

        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);  //made ack manual mode

        factory.setCommonErrorHandler(kafkaErrorHandler);

        return factory;

    }

    //    Producer


    // creating the new Topic for DLT (Dead letter topic)
    @Bean
    public NewTopic usersDltTopic(){
        return TopicBuilder.name("Users.v1.DLT").partitions(3).replicas(1).build();
    }

    // configuring the properties
    @Bean
    public ProducerFactory<String, Object> dltProducerFactory(){
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,"localhost:9092");
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class);
        return new DefaultKafkaProducerFactory<>(config);
    }

    // This bean creates a KafkaTemplate (producer helper) using the producer factory, so Spring can publish messages to the DLT topic.
    @Bean
    public KafkaTemplate<String, Object> dltKafkaTemplete(){
        return new KafkaTemplate<>(dltProducerFactory());
    }


    //Error Handler with retry 2 times without original
    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, Object> dltKafkaTemplete){
        DeadLetterPublishingRecoverer recover = new DeadLetterPublishingRecoverer(
                dltKafkaTemplete,
                (record, ex)-> new TopicPartition("Users.v1.DLT", record.partition())
        );

        FixedBackOff backOff = new FixedBackOff(1000L, 2L);

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recover, backOff);

        errorHandler.setCommitRecovered(true);

        return errorHandler;
    }



}