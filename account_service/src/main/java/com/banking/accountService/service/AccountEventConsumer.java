package com.banking.accountService.service;

import java.math.BigDecimal;
import java.util.Map;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@RequiredArgsConstructor
@Slf4j
public class AccountEventConsumer {
	private final AccountService accountService;

	/**
	 * Consume transaction.completed event from kafka
	 * credit receiver account
	 * @param payload
	 */
	@KafkaListener(topics = "transaction.completed")
	public void consumeTransactionCompleted(@Payload Map<String, Object> payload) {
		try {
			String accountNumber = (String) payload.get("accountNumber");
			BigDecimal balance = new BigDecimal(payload.get("balance").toString());

			log.info("Crediting account : {} amount : {}", accountNumber, balance);
			accountService.creditAmount(accountNumber, balance);

		} catch (Exception e) {
			log.error("Error crediting  account : {}", e.getMessage());
		}
	}
	
	/**
	 * Comsumes fraud.detected event from kafka
	 * block the flaged account
	 * @param payload
	 */
	@KafkaListener(topics = "fraud.detected")
	public void consumeFraudDetaction(@Payload Map<String, Object> payload)
	{ 
		try 
		{
		     String accountNumber = (String)payload.get("accountNumber");
		     
		     log.info("Fraud Detacted blocking account : {}",accountNumber);
		     accountService.blockAccount(accountNumber);
		}
		catch(Exception e)
		{
			log.error("Error blocking account : {}",e.getMessage());
		}
	     	
	}
}
