package com.banking.accountService.respository;

import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;

import com.banking.accountService.entity.Account;

public interface AccountRepository extends JpaRepository<Account, String>{

	boolean existsByAccountNumber(String accountNumber);

	Optional<Account> findByAccountNumber(String accountNumber);

}
