package com.jpmc.midascore.config;

import org.springframework.kafka.listener.KafkaListenerErrorHandler;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Component;

@Component("kafkaListenerErrorHandler")
public class KafkaErrorHandler implements KafkaListenerErrorHandler {

    @Override
    public Object handleError(Message<?> message, ListenerExecutionFailedException exception) {
        System.err.println("ERROR: Kafka listener failed");
        System.err.println("Message: " + message.getPayload());
        System.err.println("Exception: " + exception.getMessage());
        exception.printStackTrace();
        return null;
    }
}