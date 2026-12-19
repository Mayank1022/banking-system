package com.banking.transactionService.dto;

import java.math.BigDecimal;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import lombok.Data;

@Data
public class TransferRequest 
{
   
   @NotBlank(message = "Sender Account Number Required")	
   private String senderAccountNumber;
   
   @NotBlank(message ="Receiver Account Number Required")
   private String receiverAccountNumber;
   
   @NotNull(message ="Transfer amount required")
   @Positive(message ="Transfer amount must be greater than zero")
   private BigDecimal amount;
   
   private String description;
}
