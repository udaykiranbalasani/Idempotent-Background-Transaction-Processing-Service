package com.assessment.txn;

import com.assessment.txn.domain.ErrorCode;
import com.assessment.txn.domain.RequestValidator;
import com.assessment.txn.domain.TransactionRequest;
import com.assessment.txn.ledger.InMemoryLedger;
import com.assessment.txn.ledger.PostingResult;
import com.assessment.txn.ledger.PostingResult.Outcome;
import org.junit.jupiter.api.Test;

import java.time.Clock;

import static com.assessment.txn.TestSupport.money;
import static org.junit.jupiter.api.Assertions.*;

class LedgerTest {

    private final InMemoryLedger ledger = new InMemoryLedger(Clock.systemUTC());
    private final RequestValidator validator = new RequestValidator();

    private TransactionRequest t(String id, String type, String amount, String currency, String original) {
        return validator.validate(com.assessment.txn.domain.RawTransactionRequest.builder()
                .transactionId(id).requestId("R-" + id).sequence(1).accountId("ACC-1")
                .type(type).amount(amount).currency(currency).originalTransactionId(original).build()).request();
    }

    @Test
    void postingIsIdempotentOnTransactionId() {
        TransactionRequest credit = t("T1", "CREDIT", "100", "USD", null);
        PostingResult first = ledger.post(credit);
        PostingResult second = ledger.post(credit);
        assertEquals(Outcome.APPLIED, first.outcome());
        assertEquals(Outcome.ALREADY_APPLIED, second.outcome());
        assertEquals(first.entry(), second.entry());
        assertEquals(money("100"), ledger.balances().get("ACC-1"));
        assertEquals(1, ledger.entries().size());
    }

    @Test
    void debitCannotOverdraw() {
        ledger.post(t("T1", "CREDIT", "50", "USD", null));
        PostingResult r = ledger.post(t("T2", "DEBIT", "50.01", "USD", null));
        assertEquals(ErrorCode.INSUFFICIENT_FUNDS, r.error());
        assertEquals(money("50"), ledger.balances().get("ACC-1"));
    }

    @Test
    void currencyIsFixedByFirstPosting() {
        ledger.post(t("T1", "CREDIT", "50", "USD", null));
        assertEquals(ErrorCode.CURRENCY_MISMATCH, ledger.post(t("T2", "CREDIT", "5", "EUR", null)).error());
    }

    @Test
    void reversalCompensatesOnceAndOnlyForMatchingAmount() {
        ledger.post(t("T1", "CREDIT", "100", "USD", null));
        ledger.post(t("T2", "DEBIT", "30", "USD", null));

        assertEquals(ErrorCode.REVERSAL_AMOUNT_MISMATCH, ledger.post(t("R0", "REVERSAL", "29", "USD", "T2")).error());
        assertEquals(Outcome.APPLIED, ledger.post(t("R1", "REVERSAL", "30", "USD", "T2")).outcome());
        assertEquals(money("100"), ledger.balances().get("ACC-1"));
        assertEquals(ErrorCode.ALREADY_REVERSED, ledger.post(t("R2", "REVERSAL", "30", "USD", "T2")).error());
        assertEquals(ErrorCode.REVERSAL_TARGET_NOT_FOUND, ledger.post(t("R3", "REVERSAL", "1", "USD", "NOPE")).error());
        assertEquals(ErrorCode.REVERSAL_TARGET_NOT_FOUND, ledger.post(t("R4", "REVERSAL", "30", "USD", "R1")).error());

        assertEquals(Outcome.APPLIED, ledger.post(t("R5", "REVERSAL", "100", "USD", "T1")).outcome());
        assertEquals(money("0"), ledger.balances().get("ACC-1"));
    }
}
