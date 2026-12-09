package com.banking.accountService.dto;

import java.math.BigDecimal;
import java.time.LocalDateTime;

import com.banking.accountService.entity.AccountStatus;
import com.banking.accountService.entity.AccountType;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.RequiredArgsConstructor;

@Data
@AllArgsConstructor
@RequiredArgsConstructor
@Builder
public class AccountResponse {
	private String id;

	private String accountNumber;

	private String accountHolder;

	private String email;

	private String phone;

	private AccountType accountType;

	private AccountStatus accountStatus;

	private BigDecimal balance;

	private BigDecimal dailyTransactionLimit;

	private LocalDateTime createdAt;
}
