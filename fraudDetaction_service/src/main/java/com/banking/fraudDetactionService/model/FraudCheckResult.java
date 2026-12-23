package com.banking.fraudDetactionService.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class FraudCheckResult 
{
    private Boolean fraud;
    private String reason;
}
