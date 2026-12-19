package com.banking.transactionService.service;

import java.util.List;
import java.util.UUID;
import java.util.stream.Collector;
import java.util.stream.Collectors;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.banking.transactionService.client.AccountServiceClient;
import com.banking.transactionService.dto.TransactionResponse;
import com.banking.transactionService.dto.TransferRequest;
import com.banking.transactionService.entity.Transaction;
import com.banking.transactionService.entity.TransactionStatus;
import com.banking.transactionService.entity.TransactionType;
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

	private static final String TRANSACTION_INITIATED_TOPIC = "transaction.initiated";
	private static final String TRANSACTION_COMPLETED_TOPIC = "transaction.completed";
	private static final String TRANSACTION_REFUNDED_TOPIC = "transaction.refunded";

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
		// TODO Auto-generated method stub
		return null;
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
