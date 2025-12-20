package com.jpmc.midascore.kafka;

import com.jpmc.midascore.entity.TransactionRecord;
import com.jpmc.midascore.entity.UserRecord;
import com.jpmc.midascore.foundation.Transaction;
import com.jpmc.midascore.repository.TransactionRecordRepository;
import com.jpmc.midascore.repository.UserRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;

/**
 * Kafka listener for receiving incoming transactions from Kafka topic.
 * Validates and processes transactions, updating user balances and recording to database.
 */
@Component
public class KafkaTransactionListener {
    
    private static final Logger logger = LoggerFactory.getLogger(KafkaTransactionListener.class);
    
    @Autowired
    private UserRepository userRepository;
    
    @Autowired
    private TransactionRecordRepository transactionRecordRepository;
    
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
    @Transactional
    public void listen(
            @Payload Transaction transaction,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {
        
        logger.info("Received transaction from Kafka - Partition: {}, Offset: {}", 
                    partition, offset);
        
        try {
            logger.info("Transaction: SenderId={}, RecipientId={}, Amount={}", 
                        transaction.getSenderId(), 
                        transaction.getRecipientId(),
                        transaction.getAmount());
            
            // Validate and process transaction
            if (isValidTransaction(transaction)) {
                processTransaction(transaction);
                logger.info("Transaction processed successfully");
            } else {
                logger.warn("Transaction validation failed - discarding transaction");
            }
            
        } catch (Exception e) {
            logger.error("Error processing transaction from Kafka: {}", e.getMessage(), e);
            throw e;
        }
    }
    
    /**
     * Validates a transaction by checking:
     * - Sender exists
     * - Recipient exists
     * - Sender has sufficient balance
     */
    private boolean isValidTransaction(Transaction transaction) {
        // Check if sender exists
        Optional<UserRecord> senderOpt = userRepository.findById(transaction.getSenderId());
        if (!senderOpt.isPresent()) {
            logger.warn("Invalid transaction: Sender ID {} not found", transaction.getSenderId());
            return false;
        }
        
        // Check if recipient exists
        Optional<UserRecord> recipientOpt = userRepository.findById(transaction.getRecipientId());
        if (!recipientOpt.isPresent()) {
            logger.warn("Invalid transaction: Recipient ID {} not found", transaction.getRecipientId());
            return false;
        }
        
        // Check if sender has sufficient balance
        UserRecord sender = senderOpt.get();
        float transactionAmount = transaction.getAmount();
        if (sender.getBalance() < transactionAmount) {
            logger.warn("Invalid transaction: Sender {} has insufficient balance. Balance: {}, Required: {}", 
                       sender.getName(), sender.getBalance(), transactionAmount);
            return false;
        }
        
        return true;
    }
    
    /**
     * Processes a valid transaction by:
     * - Updating sender balance (subtract)
     * - Updating recipient balance (add)
     * - Recording transaction to database
     */
    private void processTransaction(Transaction transaction) {
        // Get sender and recipient
        UserRecord sender = userRepository.findById(transaction.getSenderId()).get();
        UserRecord recipient = userRepository.findById(transaction.getRecipientId()).get();
        float amount = transaction.getAmount();
        
        logger.info("Processing transaction: {} -> {} (Amount: {})", 
                   sender.getName(), recipient.getName(), amount);
        
        // Update balances
        sender.setBalance(sender.getBalance() - amount);
        recipient.setBalance(recipient.getBalance() + amount);
        
        // Save updated users
        userRepository.save(sender);
        userRepository.save(recipient);
        
        // Create and save transaction record
        TransactionRecord record = new TransactionRecord(sender, recipient, amount);
        transactionRecordRepository.save(record);
        
        logger.info("Balances updated - {}: {}, {}: {}", 
                   sender.getName(), sender.getBalance(),
                   recipient.getName(), recipient.getBalance());
    }
}