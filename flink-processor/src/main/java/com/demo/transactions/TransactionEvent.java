package com.demo.transactions;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;

public record TransactionEvent(
        String transactionId,
        String accountId,
        BigDecimal amount,
        String currency,
        String status,
        Instant eventTime
) implements Serializable {
}
