package com.vural.ledger;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Pattern;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

@RestController
class TransferController {
    private final Ledger ledger;

    TransferController(Ledger ledger) {
        this.ledger = ledger;
    }

    @PostMapping("/transfers")
    Ledger.Receipt transfer(@RequestHeader("Idempotency-Key") @Pattern(regexp = "[A-Za-z0-9_-]{1,80}") String key,
                            @Valid @RequestBody Transfer request) {
        return ledger.post(key, request);
    }

    @ExceptionHandler(Ledger.Rejected.class)
    ProblemDetail conflict(Ledger.Rejected ex) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, ex.getMessage());
    }
}
