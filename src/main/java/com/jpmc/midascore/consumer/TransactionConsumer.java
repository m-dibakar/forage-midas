package com.jpmc.midascore.consumer;

import com.jpmc.midascore.foundation.Transaction;
import com.jpmc.midascore.service.BalanceService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class TransactionConsumer {

    @Autowired
    private BalanceService balanceService;

    @KafkaListener(topics = "${general.kafka-topic}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(Transaction transaction) {
        System.out.println("=== RECEIVED: " + transaction);
        
        String userId = String.valueOf(transaction.getRecipientId());
        float incentive = transaction.getIncentive();
        
        balanceService.addIncentive(userId, incentive);
    }
}