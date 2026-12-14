package com.banking.payment_service.repository;

import com.banking.payment_service.entity.Payment;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface PaymentRespository extends JpaRepository<Payment, String> {

    Optional<Payment> findByRazorpayOrderId (String orderId);
}
