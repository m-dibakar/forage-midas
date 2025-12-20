package com.jpmc.midascore.kafka;

import com.jpmc.midascore.foundation.Transaction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Kafka listener for receiving incoming transactions from Kafka topic.
 * The topic name is configured in application.yml under general.kafka-topic property.
 */
@Component
public class KafkaTransactionListener {
    
    private static final Logger logger = LoggerFactory.getLogger(KafkaTransactionListener.class);
    
    /**
     * Listens to the configured Kafka topic and processes incoming transaction messages.
     * 
     * @param transaction The deserialized transaction object from Kafka message
     * @param partition The partition from which the message was received
     * @param offset The offset of the message in the partition
     */
    @KafkaListener(
        topics = "${general.kafka-topic}",
        groupId = "${spring.kafka.consumer.group-id:midas-core-consumer}",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void listen(
            @Payload Transaction transaction,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {
        
        logger.info("Received transaction from Kafka - Partition: {}, Offset: {}", 
                    partition, offset);
        
        try {
            // Deserialize and log the transaction details
            logger.info("Transaction: SenderId={}, RecipientId={}, Amount={}", 
                        transaction.getSenderId(), 
                        transaction.getRecipientId(),
                        transaction.getAmount());
            
            // Transaction is now successfully received and deserialized
            // Future processing logic will be added here in later tasks
            
        } catch (Exception e) {
            logger.error("Error processing transaction from Kafka: {}", e.getMessage(), e);
            // In production, you might want to send to a dead letter queue
            throw e;
        }
    }
}