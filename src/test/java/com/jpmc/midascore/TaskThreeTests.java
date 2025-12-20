package com.jpmc.midascore;

import com.jpmc.midascore.entity.UserRecord;
import com.jpmc.midascore.repository.UserRepository;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

@SpringBootTest
@DirtiesContext
@EmbeddedKafka(partitions = 1, brokerProperties = {"listeners=PLAINTEXT://localhost:9092", "port=9092"})
public class TaskThreeTests {
    static final Logger logger = LoggerFactory.getLogger(TaskThreeTests.class);

    @Autowired
    private KafkaProducer kafkaProducer;

    @Autowired
    private UserPopulator userPopulator;

    @Autowired
    private FileLoader fileLoader;

    @Autowired
    private UserRepository userRepository;  // ← ADD THIS

    @Test
    void task_three_verifier() throws InterruptedException {
        userPopulator.populate();
        String[] transactionLines = fileLoader.loadStrings("/test_data/mnbvcxz.vbnm");
        for (String transactionLine : transactionLines) {
            kafkaProducer.send(transactionLine);
        }
        Thread.sleep(2000);

        // ← ADD THIS BLOCK
        logger.info("----------------------------------------------------------");
        logger.info("Finding waldorf's balance...");
        logger.info("----------------------------------------------------------");
        
        UserRecord waldorf = userRepository.findByName("waldorf").orElse(null);
        if (waldorf != null) {
            logger.info("=================================");
            logger.info("WALDORF FOUND!");
            logger.info("Waldorf ID: {}", waldorf.getId());
            logger.info("Waldorf's balance: {}", waldorf.getBalance());
            logger.info("Waldorf's balance (rounded down): {}", (int) waldorf.getBalance());
            logger.info("=================================");
            logger.info("*** ANSWER: {} ***", (int) waldorf.getBalance());
            logger.info("=================================");
        } else {
            logger.error("ERROR: Waldorf user not found!");
        }

        logger.info("----------------------------------------------------------");
        logger.info("Test complete - you can stop the test now");
        logger.info("----------------------------------------------------------");
        
        // Keep test running so you can see the output
        Thread.sleep(5000);
    }
}