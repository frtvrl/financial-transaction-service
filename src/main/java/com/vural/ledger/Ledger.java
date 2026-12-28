package com.vural.ledger;

import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class Ledger {
    public record Receipt(UUID id, Transfer transfer) {}
    private record Account(long id, long balance) {}

    public static class Rejected extends RuntimeException {
        Rejected(String message) {
            super(message);
        }
    }

    private final JdbcTemplate db;

    Ledger(JdbcTemplate db) {
        this.db = db;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Receipt post(String key, Transfer request) {
        if (request.sender() == request.recipient() || request.amountMinor() <= 0) {
            throw new Rejected("Use distinct accounts and a positive amount");
        }
        // Wait for a competing request before reading its committed receipt.
        // A hash collision only serializes unrelated keys. We compare the full key below.
        db.query("select pg_advisory_xact_lock(hashtextextended(?, 0))", rs -> {}, key);
        var previous = db.query("select * from transfer where request_key = ?", (rs, row) ->
                new Receipt(rs.getObject("id", UUID.class), new Transfer(rs.getLong("sender"),
                        rs.getLong("recipient"), rs.getLong("amount"))), key);
        if (!previous.isEmpty()) {
            var receipt = previous.getFirst();
            if (!receipt.transfer().equals(request)) {
                throw new Rejected("Key already used for another transfer");
            }
            return receipt;
        }

        // Both directions acquire the same locks in the same order, before any FK writes.
        var accounts = db.query("select id, balance from account where id in (?, ?) order by id for update",
                (rs, row) -> new Account(rs.getLong(1), rs.getLong(2)), request.sender(), request.recipient());
        if (accounts.size() != 2) {
            throw new Rejected("Account missing");
        }
        var debit = accounts.getFirst().id() == request.sender() ? accounts.getFirst() : accounts.getLast();
        var credit = accounts.getFirst() == debit ? accounts.getLast() : accounts.getFirst();
        long amount = request.amountMinor();
        if (debit.balance() < amount) {
            throw new Rejected("Insufficient balance");
        }
        if (credit.balance() > Long.MAX_VALUE - amount) {
            throw new Rejected("Recipient balance would overflow");
        }

        var id = UUID.randomUUID();
        db.update("update account set balance = balance - ? where id = ?", amount, debit.id());
        db.update("update account set balance = balance + ? where id = ?", amount, credit.id());
        db.update("insert into transfer (id, request_key, sender, recipient, amount) values (?, ?, ?, ?, ?)",
                id, key, debit.id(), credit.id(), amount);
        db.update("""
                insert into outbox (event_id, payload)
                select id, jsonb_build_object('type', 'TransferPosted', 'eventId', id,
                    'sender', sender, 'recipient', recipient, 'amountMinor', amount, 'currency', 'TRY')
                from transfer where id = ?
                """, id);
        return new Receipt(id, request);
    }
}
