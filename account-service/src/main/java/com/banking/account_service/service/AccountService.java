package com.banking.account_service.service;

import com.banking.account_service.dto.CreateAccountRequest;
import com.banking.account_service.dto.CreateAccountResponse;
import com.banking.account_service.entity.Account;
import com.banking.account_service.entity.AccountStatus;
import com.banking.account_service.entity.AccountType;
import com.banking.account_service.repository.AccountRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.security.SecureRandom;

@Service
@Slf4j
@RequiredArgsConstructor
public class AccountService {

    private final AccountRepository accountRepository;
    private final SecureRandom secureRandom = new SecureRandom();

    public CreateAccountResponse createAccount(CreateAccountRequest createAccountRequest){
        log.info("Creating Account for account : " + createAccountRequest.getEmail());

        if(accountRepository.existsByEmail(createAccountRequest.getEmail())) {
            throw new RuntimeException("Account Already Exists for email " + createAccountRequest.getEmail());
        }

        Account account = Account.builder()
                .accountHolderName(createAccountRequest.getAccountHolderName())
                .email(createAccountRequest.getEmail())
                .phone(createAccountRequest.getPhone())
                .accountType(createAccountRequest.getAccountType())
                .accountStatus(AccountStatus.ACTIVE)
                .balance(createAccountRequest.getInitialDeposit())
                .accountNumber(generateAccountNumber())
                .dailyTransactionLimit(
                        createAccountRequest.getAccountType() == AccountType.SAVINGS
                        ? new BigDecimal("100000")
                                : new BigDecimal("500000")
                ).build();

        Account savedAccount = accountRepository.save(account);

        return mapToResponse(savedAccount);
    }

    public CreateAccountResponse getAccount(String accountNumber) {
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account not found"));

        return mapToResponse(account);
    }
    public BigDecimal getBalance(String accountNumber) {
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account not found"));
        return account.getBalance();
    }

    /*
        * Block account - called by Fraud detection Service via Kafka
        * @param accountNumber
    */
    public void blockAccount(String accountNumber) {

        log.info("Blocking account: {}", accountNumber);

        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account not found"));

        account.setAccountStatus(AccountStatus.BLOCKED);

        accountRepository.save(account);

        log.info("Account blocked: {}", accountNumber);
    }

    /*
        * Deduct balance from sender account.
        * Called by Transaction Service via kafka
        * @param accountNumber
        * @param amount
    */
    public void deductBalance(String accountNumber, BigDecimal amount) {

        log.info("Deducting balance {} from account: {}", amount, accountNumber);

        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account not found"));

        if (account.getAccountStatus() != AccountStatus.ACTIVE) {
            throw new RuntimeException("Account is not active " + accountNumber);
        }

        if (account.getBalance().compareTo(amount) < 0) {
            throw new RuntimeException("Insufficient funds for account " + accountNumber);
        }

        account.setBalance(account.getBalance().subtract(amount));
        accountRepository.save(account);

        log.info("Balance updated. New Balance: {}", account.getBalance());
    }

    /*
        * Credit balance
        * Called by Transaction Service via kafka
        * @param accountNumber
        * @param amount
    */
    public void creditBalance(String accountNumber, BigDecimal amount) {
        log.info("Crediting {} to account: {}", amount, accountNumber);

        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account not found"));

        account.setBalance(account.getBalance().add(amount));
        accountRepository.save(account);

        log.info("Balance Credited. New Balance: {}", account.getBalance());
    }


    private String generateAccountNumber() {
        String accountNumber;
        do {
            long number = secureRandom.nextLong(1_000_000_000_000L);
            accountNumber = String.format("%012d", number);
        } while (accountRepository.existsByAccountNumber(accountNumber));

        return accountNumber;
    }

    private CreateAccountResponse mapToResponse (Account savedAccount) {
        return CreateAccountResponse.builder()
                .id(savedAccount.getId())
                .accountNumber(savedAccount.getAccountNumber())
                .accountHolderName(savedAccount.getAccountHolderName())
                .email(savedAccount.getEmail())
                .phone(savedAccount.getPhone())
                .accountType(savedAccount.getAccountType())
                .status(savedAccount.getAccountStatus())
                .balance(savedAccount.getBalance())
                .dailyTransactionLimit(savedAccount.getDailyTransactionLimit())
                .createdAt(savedAccount.getCreatedAt())
                .updatedAt(savedAccount.getUpdatedAt())
                .build();
    }
}
