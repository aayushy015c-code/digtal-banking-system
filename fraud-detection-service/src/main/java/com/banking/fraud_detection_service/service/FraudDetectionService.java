package com.banking.fraud_detection_service.service;

import com.banking.fraud_detection_service.client.AccountServiceClient;
import com.banking.fraud_detection_service.model.FraudCheckResult;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Checks every initiated transfer against three rules (velocity, amount, balance)
 * and publishes either verification.required (suspicious → OTP) or fraud.check.clean.
 * Per-account state (counters, averages) lives in Redis so all instances share it.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class FraudDetectionService {

    private final AccountServiceClient accountServiceClient;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final RedisTemplate<String, String> redisTemplate;   // resolves to StringRedisTemplate (plain-text values, so INCR works)

    // FIXME: final + @RequiredArgsConstructor puts this in the constructor without @Value,
    //        so startup fails ("required a bean of type 'int'"). Remove final or use @ConfigurationProperties.
    @Value("${fraud.max-transactions-per-minute}")
    private int maxTransactionsPerMinute;

    // TODO: move these thresholds to a validated @ConfigurationProperties record using BigDecimal.
    @Value("${fraud.suspicious-amount-multiplier}")
    private double suspiciousAmountMultiplier;

    @Value("${fraud.max-balance-percentage}")
    private double maxBalancePercentage;

    private static final String VERIFICATION_REQUIRED_TOPIC = "verification.required";
    private static final String FRAUD_CHECK_CLEAN_RESULT_TOPIC = "fraud.check.clean";

    public void checkTransaction(Map<String, Object> payload) {

        String transactionId = (String)payload.get("transactionId");
        String accountNumber = (String)payload.get("senderAccountNumber");
        BigDecimal amount = new BigDecimal(payload.get("amount").toString());

        // FIXME: the sender was already debited (debit-first), so this is the balance AFTER the transfer.
        //        Better: carry the pre-debit balance in the transaction.initiated event.
        BigDecimal senderBalance = accountServiceClient.getBalance(accountNumber);

        log.info("Checking transaction: {} account: {} amount: {} balance: {}",
                transactionId, accountNumber, amount, senderBalance);

        FraudCheckResult result = performFraudChecks(accountNumber, amount, senderBalance);

        if(result.isFraud()) {

            log.info("Suspicious activity detected - account: {} " +
                            "reason: {} - requesting OTP verification",
                    accountNumber, result.getReason());

            Map<String, Object> verificationEvent = new HashMap<>();
            verificationEvent.put("transactionId", transactionId);
            verificationEvent.put("accountNumber", accountNumber);
            verificationEvent.put("amount", amount);
            verificationEvent.put("reason", result.getReason());

            kafkaTemplate.send(VERIFICATION_REQUIRED_TOPIC, transactionId, verificationEvent);
        }

        else {
            // Transaction is clean
            log.info("Transaction clean");

            Map<String, Object> transactionCleanEvent = new HashMap<>();
            transactionCleanEvent.put("transactionId", transactionId);
            transactionCleanEvent.put("isFraud", false);
            transactionCleanEvent.put("reason", null);

            kafkaTemplate.send(FRAUD_CHECK_CLEAN_RESULT_TOPIC, transactionId, transactionCleanEvent);

        }
    }

    // Rules run in order; the first one that fails decides the result.
    private FraudCheckResult performFraudChecks(String accountNumber,
                                                BigDecimal amount,
                                                BigDecimal senderBalance) {
        // Pattern 1: Velocity Check
        if (isVelocityExceeded(accountNumber)) {
            return new FraudCheckResult(
                    true, "Too many transactions in 60 seconds - Velocity limit exceeded");
        }

        // Pattern 2: Amount check
        // FIXME: message says 3x but the configured multiplier is 5; build it from suspiciousAmountMultiplier.
        if (isAmountSuspicious(accountNumber, amount)) {
            return new FraudCheckResult(
                    true, "Unusual transaction amount - exceeds 3x average");
        }

        // Pattern 3: Balance Check
        // FIXME: with a post-debit balance, sending the ENTIRE balance leaves 0 here,
        //        so this guard skips the rule and a full account drain is never flagged.
        if(senderBalance.compareTo(BigDecimal.ZERO) > 0
                && isBalanceCheckFailed(senderBalance, amount)) {
            return new FraudCheckResult(
                    true, "Transaction exceed 90% of account balance");
        }

        return new FraudCheckResult(false, null);
    }

    // Fixed-window counter: INCR per transfer; the 60 s window starts at the first transfer (TTL set when count == 1).
    // FIXME: fixed window lets bursts straddling the reset through (up to ~2x the limit in a few seconds).
    //        Use a sliding window (Redis sorted set keyed by transactionId) instead.
    // FIXME: INCR and EXPIRE are separate calls; if EXPIRE never runs, the key never expires
    //        and every future transfer from this account is flagged. Make it atomic (Lua/MULTI).
    private boolean isVelocityExceeded(String accountNumber) {
        String key = "fraud:velocity" + accountNumber;
        Long count = redisTemplate.opsForValue().increment(key);

        if (count != null && count == 1) {
            redisTemplate.expire(key, 60, TimeUnit.SECONDS);
        }

        log.info("Velocity check - account: {} count: {}/{}",
                accountNumber, count, maxTransactionsPerMinute);

        return count != null && count > maxTransactionsPerMinute;
    }

    // Flags amounts above (stored average x multiplier). The first transfer only seeds the average.
    // FIXME: the average is updated BEFORE the decision and includes suspicious amounts,
    //        so it can be "trained" upward. Update it only from completed transfers.
    // FIXME: (avg + amount) / 2 is a 50/50 moving average, not a mean. Store sum and count (Redis hash).
    // FIXME: get -> compute -> set is not atomic; concurrent transfers from one account can lose an update.
    private boolean isAmountSuspicious(String accountNumber, BigDecimal amount) {

        String avgKey = "fraud:avg_amount" + accountNumber;
        String avgStr = redisTemplate.opsForValue().get(avgKey);

        if(avgStr == null) {
            redisTemplate.opsForValue().set(avgKey, amount.toString());
            return false;
        }

        BigDecimal avgAmount = new BigDecimal(avgStr);
        BigDecimal threshold = avgAmount.multiply(
                BigDecimal.valueOf(suspiciousAmountMultiplier));

        // Update running average
        BigDecimal newAvg = avgAmount.add(amount)
                .divide(BigDecimal.valueOf(2), 2, RoundingMode.HALF_UP);

        redisTemplate.opsForValue().set(avgKey, newAvg.toString());

        log.info("Amount check - amount: {} threshold: {} suspicious: {}",
                amount, threshold, amount.compareTo(threshold) > 0);

        return amount.compareTo(threshold) > 0;
    }

    // FIXME: senderBalance is post-debit, so "amount > 90% of balance" actually flags
    //        anything above ~47% of the original balance (A > 0.9 x (B - A)).
    private boolean isBalanceCheckFailed(BigDecimal senderBalance, BigDecimal amount) {

        BigDecimal maxAllowed = senderBalance.multiply(
                BigDecimal.valueOf(maxBalancePercentage));

        log.info("Balance check - amount: {} maxAllowed: {} suscpious: {}",
                amount, maxAllowed, amount.compareTo(maxAllowed) > 0);

        return amount.compareTo(maxAllowed) > 0;

    }

}