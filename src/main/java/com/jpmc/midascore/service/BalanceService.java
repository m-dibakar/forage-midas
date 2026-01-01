package com.jpmc.midascore.service;

import com.jpmc.midascore.foundation.Balance;
import org.springframework.stereotype.Service;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class BalanceService {
    private final Map<String, Float> balances = new ConcurrentHashMap<>();

    public void addIncentive(String userId, float incentive) {
        balances.merge(userId, incentive, Float::sum);
        System.out.println("Balance for user " + userId + " is now: " + balances.get(userId));
    }

    public Balance getBalance(String userId) {
        float amount = balances.getOrDefault(userId, 0.0f);
        return new Balance(amount);
    }
}