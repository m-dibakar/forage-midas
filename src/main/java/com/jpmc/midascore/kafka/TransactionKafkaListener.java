package com.jpmc.midascore.kafka;

import com.jpmc.midascore.foundation.Transaction;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

@Component
public class TransactionKafkaListener {
    //stores all received transactions in memory
    private final List<Transaction> receivedTransactions = new ArrayList<>();

    // this method is automatically called when a message arrives in kafka
    @KafkaListener(
        topics = "${general.kafka-topic}",
        groupId = "trader-updates"
    )
    public void listen(Transaction transaction){
        receivedTransactions.add(transaction);
        System.out.println("Received transaction: "+transaction);
    }

    // Used by tests to verify messages were received
    public List<Transaction> getReceivedTransactions() {
        return receivedTransactions;
    }

}
