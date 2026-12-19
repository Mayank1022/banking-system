package com.banking.transactionService.dto;

import java.math.BigDecimal;
import java.time.LocalDateTime;

import com.banking.transactionService.entity.TransactionStatus;
import com.banking.transactionService.entity.TransactionType;

import lombok.Builder;
import lombok.Data;

@Data
@Builder
public class TransactionResponse {
	private String id;

	private String senderAccountNumber;

	private String receiverAccountNumber;

	private BigDecimal amount;

	private TransactionType type;

	private TransactionStatus status;

	private String description;

	private String failureReason;

	private String referenceNumber;

	private LocalDateTime createdAt;

	private LocalDateTime completedAt;
}
