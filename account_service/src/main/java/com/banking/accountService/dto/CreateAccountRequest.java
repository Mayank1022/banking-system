package com.banking.accountService.dto;

import java.math.BigDecimal;

import com.banking.accountService.entity.AccountType;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import lombok.Data;

@Data
public class CreateAccountRequest 
{
	@NotBlank(message = "Account Holder Name Required")
    private String accountHolderName;
    
	@NotBlank(message = "Email Required")
    private String email;
    
	@NotBlank(message ="Phone Number Required")
    private String phone;
    
	@NotNull(message = "initial deposite required")
	@Positive(message = "Deposite must be positive")
    private BigDecimal intialDeposite;
    
	@NotNull(message = "Account type required")
    private AccountType accountType;
}
