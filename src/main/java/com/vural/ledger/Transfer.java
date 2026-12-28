package com.vural.ledger;

import jakarta.validation.constraints.Positive;

public record Transfer(@Positive long sender, @Positive long recipient, @Positive long amountMinor) {}
