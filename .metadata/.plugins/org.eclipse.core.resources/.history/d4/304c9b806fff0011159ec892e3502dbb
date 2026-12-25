package com.banking.fraudDetactionService.service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.banking.fraudDetactionService.client.AccountServiceClient;
import com.banking.fraudDetactionService.model.FraudCheckResult;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
@RequiredArgsConstructor
public class FraudDetectionService {

	@Value("${fraud.max-transaction-per-minute}")
	private int maxTransactionPerMinut;

	@Value("${fraud.suspicious-amount-mulitplier}")
	private int suspiciousAmountMultiplier;

	@Value("${fraud.max-balance-percentage}")
	private double maxBalancePercentage;

	private final AccountServiceClient accountServiceClient;
	private final KafkaTemplate<String, Object> kafkaTemplate;
	private final RedisTemplate<String, String> redisTemplate;

	private static final String VERIFICATION_REQUIRED_TOPIC = "verification.required";
	private static final String FRAUD_CHECK_RESULT_CLEAN = "fraud.check.clean";

	public void checkTransaction(Map<String, Object> payload) {
		String transactionId = (String) payload.get("transactionId");
		String accountNumber = (String) payload.get("senderAccountNumber");
		BigDecimal amount = new BigDecimal(payload.get("amount").toString());

		BigDecimal senderBalance = accountServiceClient.getBalance(accountNumber);

		log.info("checking transaction : {} account :{} amount :{} balance :{}", transactionId, accountNumber, amount,
				senderBalance);

		FraudCheckResult checkResult = performFraudCheck(accountNumber, amount, senderBalance);

		if (checkResult.getFraud()) {
			log.info("Suspicious activity detected - account : {}, reason : {}", accountNumber,
					checkResult.getReason());

			// verifiying the user through otp -> publish event which is consume by
			// transaction_service

			Map<String, Object> verificationEvent = new HashMap<>();
			verificationEvent.put("transactionId", transactionId);
			verificationEvent.put("accountNumber", accountNumber);
			verificationEvent.put("amount", amount);
			verificationEvent.put("reason", checkResult.getReason());

			kafkaTemplate.send(VERIFICATION_REQUIRED_TOPIC, transactionId, verificationEvent);
		} else {
			log.info("Transaction Clean");

			Map<String, Object> transactionCleanEvent = new HashMap<>();
			transactionCleanEvent.put("transactionId", transactionId);
			transactionCleanEvent.put("isFraud", false);
			transactionCleanEvent.put("reason", null);

			kafkaTemplate.send(FRAUD_CHECK_RESULT_CLEAN, transactionId, transactionCleanEvent);
		}

	}

	private FraudCheckResult performFraudCheck(String accountNumber, BigDecimal amount, BigDecimal senderBalance) {
		// Pattern 1 : Velocity Check - number of transactions in perticular time

		if (isVelocityExceeded(accountNumber)) {
			return new FraudCheckResult(true, "Too many transaction exceeded - Velocity limit exceeded");
		}

		// Pattern 2 : average amount check
		if (isAmountSuspicious(accountNumber, amount)) {
			return new FraudCheckResult(true, "Unusual transaction amount - exceeds 3x your average");
		}

		// pattern 3 : Balance check
		if (senderBalance.compareTo(BigDecimal.ZERO) > 0 && isBalanceCheckFailed(senderBalance, amount)) {
			return new FraudCheckResult(true, "Transaction amount  is large - more than 90% for your balance");

		}

		return new FraudCheckResult(false, null);

	}

	private boolean isBalanceCheckFailed(BigDecimal senderBalance, BigDecimal amount) {
		BigDecimal maxAllowedAmount = senderBalance.multiply(new BigDecimal(maxBalancePercentage));

		log.info(" is  amount is greater than maxAllowedAmount : {}", amount.compareTo(maxAllowedAmount) > 0);

		return amount.compareTo(maxAllowedAmount) > 0;
	}

	private boolean isAmountSuspicious(String accountNumber, BigDecimal amount) {
		String avgKey = "fraud:avg_amount" + accountNumber;
		String avgStr = redisTemplate.opsForValue().get(avgKey);

		if (avgStr == null) {
			redisTemplate.opsForValue().set(avgKey, amount.toString());
			return false;
		}

		BigDecimal avgAmount = new BigDecimal(avgStr);
		BigDecimal threshold = avgAmount.multiply(BigDecimal.valueOf(maxTransactionPerMinut));

		BigDecimal newAvg = avgAmount.add(amount).divide(BigDecimal.valueOf(2), 2, RoundingMode.HALF_UP);

		redisTemplate.opsForValue().set(avgKey, newAvg.toString());

		log.info("Amount check - amount : {} thresold : {}", amount, threshold, amount.compareTo(threshold) > 0);

		return amount.compareTo(threshold) > 0;
	}

	private boolean isVelocityExceeded(String accountNumber) {
		String key = "fraud:velocity" + accountNumber;
		Long count = redisTemplate.opsForValue().increment(key);

		if (count != null && count == 1) {
			redisTemplate.expire(key, 10, TimeUnit.SECONDS);
		}

		log.info("Velocity check - account : {} count {}/{}", accountNumber, count, maxTransactionPerMinut);

		return count != null && count > maxTransactionPerMinut;
	}

}
