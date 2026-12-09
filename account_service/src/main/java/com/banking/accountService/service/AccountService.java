package com.banking.accountService.service;

import java.math.BigDecimal;

import com.banking.accountService.dto.AccountResponse;
import com.banking.accountService.dto.CreateAccountRequest;

public interface AccountService {
    
	/**
	 * 
	 * @param request
	 * @return
	 */
	AccountResponse createAccount(CreateAccountRequest request);

	/**
	 * 
	 * @param accountNumber
	 * @return
	 */
	AccountResponse getAccount(String accountNumber);
	
    /**
     * 
     * @param accountNumber
     * @return
     */
	BigDecimal getBalance(String accountNumber);

	/**
	 * 
	 * @param accountNumber
	 */
	void blockAccount(String accountNumber);
    
	/**
	 * 
	 * @param accountNumber
	 * @param amount
	 */
	void deductBalance(String accountNumber, BigDecimal amount);

	/**
	 * 
	 * @param accountNumber
	 * @param amount
	 */
	void creditAmount(String accountNumber, BigDecimal amount);

}
