package com.jpmc.midascore.foundation;

/**
 * Model class to deserialize the incentive API response
 */
public class Incentive {
    private float amount;

    public Incentive() {
    }

    public Incentive(float amount) {
        this.amount = amount;
    }

    public float getAmount() {
        return amount;
    }

    public void setAmount(float amount) {
        this.amount = amount;
    }
}