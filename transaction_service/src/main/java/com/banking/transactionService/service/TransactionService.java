package com.banking.transactionService.service;

import java.util.List;

import com.banking.transactionService.dto.TransactionResponse;
import com.banking.transactionService.dto.TransferRequest;

public interface TransactionService {
	TransactionResponse transfer(TransferRequest request);

	TransactionResponse getTransaction(String transactionId);

	List<TransactionResponse> getTransactionHistory(String accountNumber);

	TransactionResponse verifyOTP(String transactionId, String otp);

	void processCleanResult(String transactionId);
}
