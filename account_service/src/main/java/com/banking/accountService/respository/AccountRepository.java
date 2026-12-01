package com.banking.accountService.respository;

import org.springframework.data.jpa.repository.JpaRepository;

import com.banking.accountService.entity.Account;

public interface AccountRepository extends JpaRepository<Account, String>{

}
