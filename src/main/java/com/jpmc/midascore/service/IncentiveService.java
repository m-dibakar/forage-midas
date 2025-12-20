package com.jpmc.midascore.service;

import com.jpmc.midascore.foundation.Incentive;
import com.jpmc.midascore.foundation.Transaction;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

/**
 * Service to interact with the Incentive API
 */
@Service
public class IncentiveService {
    
    private static final String INCENTIVE_API_URL = "http://localhost:8080/incentive";
    
    @Autowired
    private RestTemplate restTemplate;
    
    /**
     * Calls the incentive API with a transaction and returns the incentive amount
     * 
     * @param transaction The transaction to get incentive for
     * @return The incentive amount (>= 0)
     */
    public float getIncentive(Transaction transaction) {
        try {
            // Post the Transaction object directly - Spring handles serialization
            Incentive incentive = restTemplate.postForObject(
                INCENTIVE_API_URL, 
                transaction, 
                Incentive.class
            );
            
            return incentive != null ? incentive.getAmount() : 0.0f;
        } catch (Exception e) {
            // Log the error and return 0 if API call fails
            System.err.println("Error calling incentive API: " + e.getMessage());
            return 0.0f;
        }
    }
}