package com.banking.notificationService.service;

import java.math.BigDecimal;
import java.util.Map;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
public class NotificationService {
	
	@KafkaListener(topics= "transaction.otp.generated")
	public void consumeOtpGenerated(@Payload Map<String, Object> payload) {
		try {
			String transactionId = (String) payload.get("transactionId");
			String accountNumber = (String) payload.get("accountNumber");
			String otp = (String) payload.get("OTP");
			String reason = (String) payload.get("reason");
			BigDecimal amount = new BigDecimal(payload.get("amount").toString());

			sendAlert(accountNumber,"TRANSACTION_VERIFICATION_REQUIRED",
					String.format("Suspicious activity detected on your account ." + "Reason: %s"
							+ "A transaction of %s is pending verification. " + "Your OTP is : %s. Valid for 5 minuts. "
							+ "If this wasn't you ignore message"));

		} catch (Exception e) {
			log.error("Error sending OTP notification: {}", e.getMessage());
		}
	}

	private void sendAlert(String accountNumber ,String subject, String message) 
	{
		
		
	}
}
