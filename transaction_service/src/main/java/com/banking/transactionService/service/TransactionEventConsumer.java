package com.banking.transactionService.service;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import com.banking.transactionService.entity.Transaction;
import com.banking.transactionService.entity.TransactionStatus;
import com.banking.transactionService.repository.TransactionRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionEventConsumer {

	private final TransactionRepository transactionRepository;
	private final TransactionService transactionService;
	private final RedisTemplate<String, String> redisTemplate;
	private final KafkaTemplate<String, Object> kafkaTemplate;
	private final static int OTP_EXPIREY_MINUTE = 5;
	private final static String TRANSACTION_OTP_GENERATED_TOPIC = "transaction.otp.generated";

	/**
	 * consume verification.required generate otp and ask user to verify
	 * 
	 * @param payloa
	 */
	@KafkaListener(topics = "verification.required")
	public void consumeVerificationRequired(@Payload Map<String, Object> payload) {

		try {
			String transactionId = (String) payload.get("transactionId");
			String accountNumber = (String) payload.get("accountNumber");
			String reason = (String) payload.get("reason");

			log.info("transaction required - transaction :{} reason : {}", transactionId, reason);

			Transaction transaction = transactionRepository.findById(transactionId).orElseThrow(() -> {
				return new RuntimeException("Transaction not found" + transactionId);
			});

			// if the transaction is not processing it means either it is
			// completed or flagged
			if (transaction.getStatus() != TransactionStatus.PROCESSING) {
				log.warn("Transactio {} not PROCESSING - skipping", transactionId);
				return;
			}

			// generate 6 digit otp
			String otp = String.format("%06d", (Math.random() * 900000) + 100000);

			// store otp in redis and expires in 5 min
			String otpKey = "verification:otp" + transactionId;
			redisTemplate.opsForValue().set(otpKey, otp, OTP_EXPIREY_MINUTE, TimeUnit.MINUTES);

			// update status processing -> pending verification
			transaction.setStatus(TransactionStatus.PENDING_VERIFICATION);
			transactionRepository.save(transaction);

			log.info("OTP generated for transaction : {} expires in {} min", transactionId, OTP_EXPIREY_MINUTE);

			// notify user -> by publishing event consume by notification service
			Map<String, Object> otpEvent = new HashMap<>();
			otpEvent.put("transactionId", transactionId);
			otpEvent.put("accountNumber", accountNumber);
			otpEvent.put("reason", reason);
			otpEvent.put("OTP", otp);
			otpEvent.put("amount", payload.get("amount"));

			kafkaTemplate.send(TRANSACTION_OTP_GENERATED_TOPIC, transactionId, otpEvent);

		} catch (Exception e) {
			log.error("Error handling verification required : {}", e.getMessage());
		}

	}

	@KafkaListener(topics = "fraud.check.clean")
	public void consumeFraudCheckCleanResult(@Payload Map<String, Object> payload) {
		try {
			String transactionId = (String) payload.get("trasnactionId");
			transactionService.processCleanResult(transactionId);

		} catch (Exception e) {
			log.error("Error processing fraud check result : {}", e.getMessage());
		}
	}
}
