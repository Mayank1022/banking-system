package com.banking.transactionService.service;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.banking.transactionService.client.AccountServiceClient;
import com.banking.transactionService.dto.TransactionResponse;
import com.banking.transactionService.dto.TransferRequest;
import com.banking.transactionService.entity.Transaction;
import com.banking.transactionService.entity.TransactionStatus;
import com.banking.transactionService.entity.TransactionType;
import com.banking.transactionService.event.TransactionCompletedEvent;
import com.banking.transactionService.event.TransactionInitiatedEvent;
import com.banking.transactionService.repository.TransactionRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@RequiredArgsConstructor
@Slf4j
public class TransactionServiceImpl implements TransactionService {
	private final TransactionRepository transactionRepository;
	private final AccountServiceClient accountServiceClient;
	private final KafkaTemplate<String, Object> kafkaTemplate;
	private final RedisTemplate<String, String> redisTemplate;

	private static final String TRANSACTION_INITIATED_TOPIC = "transaction.initiated";
	private static final String TRANSACTION_COMPLETED_TOPIC = "transaction.completed";
	private static final String TRANSACTION_REFUNDED_TOPIC = "transaction.refunded";
	private static final String FRAUD_DETECTED_TOPIC = "fraud.detected";

	/**
	 * SAGA step 1 : Initiate transfer deduct from sender via feign saves
	 * transaction as processing publish event to kafka for fraud
	 * 
	 */
	@Override
	public TransactionResponse transfer(TransferRequest request) {
		log.info("SAGA initated transfer {} -> {}  amount {}", request.getSenderAccountNumber(),
				request.getReceiverAccountNumber(), request.getAmount());

		// SAGA step 1 -> deduct balance
		accountServiceClient.deductBalance(request.getSenderAccountNumber(), request.getAmount());

		Transaction transaction = new Transaction();
		transaction.setReceiverAccountNumber(request.getReceiverAccountNumber());
		transaction.setSenderAccountNumber(request.getSenderAccountNumber());
		transaction.setAmount(request.getAmount());
		transaction.setType(TransactionType.TRANSFER);
		transaction.setStatus(TransactionStatus.PROCESSING);
		transaction.setReferenceNumber(UUID.randomUUID().toString());

		Transaction savedTransaction = transactionRepository.save(transaction);
		log.info("Transaction saved as Processing: {}", savedTransaction.getId());

		// SAGA step 2 : publish event for fraud detection
		TransactionInitiatedEvent event = new TransactionInitiatedEvent(savedTransaction.getId(),
				savedTransaction.getSenderAccountNumber(), savedTransaction.getReceiverAccountNumber(),
				savedTransaction.getAmount(), savedTransaction.getDescription());

		kafkaTemplate.send(TRANSACTION_INITIATED_TOPIC, savedTransaction.getId(), event);
		log.info("TransactionInitated event publish : {}", savedTransaction.getId());

		return mapToResponse(savedTransaction);
	}

	@Override
	public TransactionResponse getTransaction(String transactionId) {
		return mapToResponse(transactionRepository.findById(transactionId)
				.orElseThrow(() -> new RuntimeException("Transaction Not Found :" + transactionId)));

	}

	@Override
	public List<TransactionResponse> getTransactionHistory(String accountNumber) {
		return transactionRepository.findBySenderAccountNumberOrderByCreatedAtDesc(accountNumber).stream()
				.map(response -> mapToResponse(response)).collect(Collectors.toList());
	}

	@Override
	public TransactionResponse verifyOTP(String transactionId, String otp) {
		log.info("OTP verification for transaction: {}", transactionId);

		Transaction transaction = transactionRepository.findById(transactionId)
				.orElseThrow(() -> new RuntimeException("Transaction Not Found :" + transactionId));

		String otpKey = "verification:otp" + transactionId;
		String storedOtp = redisTemplate.opsForValue().get(otpKey);

		if (storedOtp == null) {
			// otp expired
			log.warn("OTP expired for transaction: {}", transactionId);
			compensateTransaction(transaction, "OTP expired - transaction cancelled and amount refunded");
			return mapToResponse(transaction);
		}

		if (!storedOtp.equals(otp)) {
			// BLOCK account and refund
			log.warn("Wrong OTP - blocking account and refund : {}", transactionId);
			redisTemplate.delete(otpKey);
			blockAccountAndCompensate(transaction,
					"Wrong OTP entered - transaction cancelled" + "account blocked for security");

			return mapToResponse(transaction);

		}

		// otp correct complete transaction
		log.info("OTP verified - completing transaction : {}", transactionId);
		redisTemplate.delete(otpKey);
		completeTransaction(transaction);
		return mapToResponse(transaction);

	}
	
	@Override
	public void processCleanResult(String transactionId) {
		
		Transaction transaction = transactionRepository.findById(transactionId)
				.orElseThrow(() -> new RuntimeException("Transaction Not Found :" + transactionId));
		
		if(transaction.getStatus() != TransactionStatus.PROCESSING)
		{
			log.warn("Transaction : {} not processing - skipping", transactionId);
			return;
		}
		
		completeTransaction(transaction);
	}

	private void completeTransaction(Transaction transaction) {
		transaction.setStatus(TransactionStatus.COMPLETED);
		transaction.setCompletedAt(LocalDateTime.now());
		transactionRepository.save(transaction);

		TransactionCompletedEvent completedEvent = new TransactionCompletedEvent(transaction.getId(),
				transaction.getSenderAccountNumber(), transaction.getReceiverAccountNumber(), transaction.getAmount(),
				transaction.getDescription());

		kafkaTemplate.send(TRANSACTION_COMPLETED_TOPIC, transaction.getId(), completedEvent);

		log.info("SAGA COMPLETED - Transaction {} completed", transaction.getId());

	}

	private void blockAccountAndCompensate(Transaction transaction, String reason) {

		// Publish fraud.detected -> Account service will block account
		Map<String, Object> fraudDetected = new HashMap<>();
		fraudDetected.put("transactionId", transaction.getId());
		fraudDetected.put("reason", reason);
		fraudDetected.put("accountNumber", transaction.getSenderAccountNumber());

		kafkaTemplate.send(FRAUD_DETECTED_TOPIC, transaction.getId(), fraudDetected);
		log.warn("Fraud Detected during transaction : {} and account : {} will block", transaction.getId(),
				transaction.getSenderAccountNumber());

		// SAGA compensation refunded
		compensateTransaction(transaction, reason);
	}

	private void compensateTransaction(Transaction transaction, String reason) {
		log.warn("SAGA compensation  - refunding : {} amount : {}", transaction.getSenderAccountNumber(),
				transaction.getAmount());

		// credit back to sender
		accountServiceClient.creditBalance(transaction.getSenderAccountNumber(), transaction.getAmount());

		transaction.setStatus(TransactionStatus.FLAGGED);
		transaction.setFailureReason(reason + "- SAGA compensation execited amount refunded at " + LocalDateTime.now());
		transactionRepository.save(transaction);

		// publish refund event - Notification service will alert user
		Map<String, Object> refundEvent = new HashMap<>();
		refundEvent.put("transactionId", transaction.getId());
		refundEvent.put("senderAccountNumber", transaction.getSenderAccountNumber());
		refundEvent.put("reason", transaction.getFailureReason());
		refundEvent.put("amount", transaction.getAmount());

		kafkaTemplate.send(TRANSACTION_REFUNDED_TOPIC, transaction.getId(), refundEvent);

		log.info("SAGA compensation completed - {} refunded to {}", transaction.getAmount(),
				transaction.getSenderAccountNumber());

	}

	private TransactionResponse mapToResponse(Transaction transaction) {
		return TransactionResponse.builder().id(transaction.getId())
				.senderAccountNumber(transaction.getSenderAccountNumber())
				.receiverAccountNumber(transaction.getReceiverAccountNumber()).amount(transaction.getAmount())
				.description(transaction.getDescription()).completedAt(transaction.getCompletedAt())
				.createdAt(transaction.getCreatedAt()).failureReason(transaction.getFailureReason())
				.referenceNumber(transaction.getReferenceNumber()).status(transaction.getStatus())
				.type(transaction.getType()).build();
	}

}
