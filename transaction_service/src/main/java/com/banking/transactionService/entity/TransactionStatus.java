package com.banking.transactionService.entity;

/**
 * trancation life cycle pending -> processing -> completed ->
 * pending_verification(suspicious detected) -> completed (verified) -> flagged
 * (saga refund) -> failed -> flagged
 */

public enum TransactionStatus {
	PENDING, PROCESSING, COMPLETED, PENDING_VERIFICATION, FLAGGED, FAILED;
}
