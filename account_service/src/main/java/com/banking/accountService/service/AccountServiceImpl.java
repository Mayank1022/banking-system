package com.banking.accountService.service;

import java.math.BigDecimal;
import java.security.SecureRandom;

import org.springframework.stereotype.Service;

import com.banking.accountService.dto.AccountResponse;
import com.banking.accountService.dto.CreateAccountRequest;
import com.banking.accountService.entity.Account;
import com.banking.accountService.entity.AccountStatus;
import com.banking.accountService.entity.AccountType;
import com.banking.accountService.respository.AccountRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@RequiredArgsConstructor
@Slf4j
@Service
public class AccountServiceImpl implements AccountService {

	private final AccountRepository accountRepository;
	private final static SecureRandom random = new SecureRandom();

	@Override
	public AccountResponse createAccount(CreateAccountRequest request) {
		log.info("creating account for : {}", request.getEmail());

		Account account = new Account();
		account.setAccountHolder(request.getAccountHolderName());
		account.setAccountStatus(AccountStatus.ACTIVE);
		account.setAccountNumber(accountNumberGenerator());
		account.setAccountType(request.getAccountType());
		account.setBalance(request.getIntialDeposite());
		account.setEmail(request.getEmail());
		account.setPhone(request.getPhone());
		account.setDailyTransactionLimit(
				request.getAccountType() == AccountType.SAVING ? new BigDecimal("100000") : new BigDecimal("500000"));

		Account savedAccount = accountRepository.save(account);
		log.info("Account created successfully : {}", savedAccount.getAccountNumber());

		return mapToResponse(savedAccount);

	}

	@Override
	public AccountResponse getAccount(String accountNumber) {

		return mapToResponse(accountDetails(accountNumber));
	}

	@Override
	public BigDecimal getBalance(String accountNumber) {
		Account account = accountDetails(accountNumber);
		return account.getBalance();
	}

	/**
	 * called by fraud detection service via kafka
	 */
	@Override
	public void blockAccount(String accountNumber) {
		Account account = accountDetails(accountNumber);
		AccountStatus status = account.getAccountStatus();
		if (status == AccountStatus.BLOCKED || status == AccountStatus.CLOSED) {
			throw new RuntimeException(accountNumber + " has been Blocked or Closed");
		}

		account.setAccountStatus(AccountStatus.BLOCKED);
		accountRepository.save(account);
	}

	/**
	 * deduct balance from sender via transaction service
	 */
	@Override
	public void deductBalance(String accountNumber, BigDecimal amount) {
		Account account = accountDetails(accountNumber);
		BigDecimal balance = account.getBalance();

		if (amount.compareTo(account.getDailyTransactionLimit()) < 0 && amount.compareTo(balance) < 0) {
			balance = balance.subtract(amount);
			account.setBalance(balance);
			accountRepository.save(account);
		} else {
			throw new RuntimeException("Please enter valid amount it exits daily transaction limit or account balance");
		}

	}

	@Override
	public void creditAmount(String accountNumber, BigDecimal amount) {
		Account account = accountDetails(accountNumber);
		BigDecimal balance = account.getBalance();

		if (amount.compareTo(account.getDailyTransactionLimit()) < 0) {
			balance = balance.add(amount);
			account.setBalance(balance);
			accountRepository.save(account);
		} else {
			throw new RuntimeException("Your Amount exits daily transaction limit");
		}
	}

	/**
	 * mapping the response
	 * 
	 * @param account
	 * @return
	 */
	private AccountResponse mapToResponse(Account account) {
		return AccountResponse.builder().id(account.getId()).accountHolder(account.getAccountHolder())
				.accountNumber(account.getAccountNumber()).email(account.getEmail()).phone(account.getPhone())
				.accountStatus(account.getAccountStatus()).accountType(account.getAccountType())
				.dailyTransactionLimit(account.getDailyTransactionLimit()).balance(account.getBalance())
				.createdAt(account.getCreatedAt()).build();
	}

	/*
	 * method for generate unique 12 digit account number
	 */
	private String accountNumberGenerator() {

		String accountNumber;

		do {
			Long number = random.nextLong(1_000_000_000_000L);

			accountNumber = String.format("%012", number);

		} while (accountRepository.existsByAccountNumber(accountNumber));

		return accountNumber;
	}

	/*
	 * fetching account details using accountNumber
	 */
	private Account accountDetails(String accountNumber) {
		Account account = accountRepository.findByAccountNumber(accountNumber).orElse(null);
		if (account == null) {
			throw new RuntimeException("Account Does not exist : " + accountNumber);
		}
		return account;
	}

}
