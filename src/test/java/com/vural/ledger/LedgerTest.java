package com.vural.ledger;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest(properties = "relay.enabled=false")
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 1, topics = "transfers.v1", kraft = true,
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@DirtiesContext
class LedgerTest {
    static final String SCHEMA = "ledger_" + UUID.randomUUID().toString().replace("-", "");
    static final String URL = System.getenv("TEST_DATABASE_URL");
    static final String USER = System.getenv("TEST_DATABASE_USER");
    static final String PASSWORD = System.getenv("TEST_DATABASE_PASSWORD");
    static final Transfer REQUEST = new Transfer(1, 2, 75);

    static void execute(String sql) throws SQLException {
        try (var conn = DriverManager.getConnection(URL, USER, PASSWORD); var stmt = conn.createStatement()) {
            stmt.execute(sql);
        }
    }

    @DynamicPropertySource
    static void isolate(DynamicPropertyRegistry registry) throws SQLException {
        execute("create schema " + SCHEMA);
        registry.add("spring.datasource.url", () -> URL);
        registry.add("spring.datasource.username", () -> USER);
        registry.add("spring.datasource.password", () -> PASSWORD);
        registry.add("spring.datasource.hikari.schema", () -> SCHEMA);
    }

    @AfterAll
    static void cleanup() throws SQLException {
        execute("drop schema " + SCHEMA + " cascade");
    }

    @Autowired Ledger ledger;
    @Autowired JdbcTemplate db;
    @Autowired MockMvc http;
    @Autowired OutboxRelay relay;
    @Autowired EmbeddedKafkaBroker broker;
    @Autowired ObjectMapper json;

    @BeforeEach
    void seed() {
        assertEquals(SCHEMA, db.queryForObject("select current_schema()", String.class));
        db.execute("truncate outbox, transfer, account");
        db.update("insert into account values (1, 100), (2, 100), (3, 0)");
    }

    void verifyState(long a, long b, long c, int count) {
        assertEquals(List.of(a, b, c), db.queryForList("select balance from account order by id", Long.class));
        assertEquals(count, db.queryForObject("select count(*) from transfer", Integer.class));
        assertEquals(count, db.queryForObject("select count(*) from outbox", Integer.class));
    }

    @Test
    void duplicateReturnsOriginalReceipt() {
        assertEquals(ledger.post("a", REQUEST), ledger.post("a", REQUEST));
        verifyState(25, 175, 0, 1);
    }

    @Test
    void httpConflictDoesNotChangeBalances() throws Exception {
        ledger.post("a", REQUEST);
        http.perform(post("/transfers").header("Idempotency-Key", "a").contentType("application/json")
                .content(json.writeValueAsString(new Transfer(1, 2, 1))))
                .andExpect(status().isConflict()).andExpect(jsonPath("$.detail").value("Key already used for another transfer"));
        verifyState(25, 175, 0, 1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "-1", "1.25", "null"})
    void invalidAmounts(String amount) throws Exception {
        http.perform(post("/transfers").header("Idempotency-Key", "a").contentType("application/json")
                .content("{\"sender\":1,\"recipient\":2,\"amountMinor\":" + amount + "}"))
                .andExpect(status().isBadRequest());
        verifyState(100, 100, 0, 0);
    }

    @Test
    void requiresValidKey() throws Exception {
        http.perform(post("/transfers").header("Idempotency-Key", "bad key").contentType("application/json")
                .content(json.writeValueAsString(REQUEST))).andExpect(status().isBadRequest());
        verifyState(100, 100, 0, 0);
    }

    @Test
    void missingAccountAndSelfTransferAreRejected() {
        assertThrows(Ledger.Rejected.class, () -> ledger.post("x", new Transfer(1, 4, 10)));
        assertThrows(Ledger.Rejected.class, () -> ledger.post("x", new Transfer(1, 1, 10)));
        verifyState(100, 100, 0, 0);
    }

    @Test
    void rejectsOverflow() {
        db.update("update account set balance = ? where id = 2", Long.MAX_VALUE);
        assertThrows(Ledger.Rejected.class, () -> ledger.post("x", REQUEST));
        verifyState(100, Long.MAX_VALUE, 0, 0);
    }

    @Test
    void lateFailureRollsBackBothAccountsAndAllowsRetry() {
        db.execute("alter table outbox add constraint simulated_failure check (false)");
        try {
            assertThrows(DataIntegrityViolationException.class, () -> ledger.post("retry", REQUEST));
            verifyState(100, 100, 0, 0);
        } finally {
            db.execute("alter table outbox drop constraint simulated_failure");
        }
        ledger.post("retry", REQUEST);
        verifyState(25, 175, 0, 1);
    }

    private <T> List<T> race(Callable<T> first, Callable<T> second) throws Exception {
        var start = new CyclicBarrier(2);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var a = executor.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return first.call();
            });
            var b = executor.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return second.call();
            });
            return List.of(a.get(10, TimeUnit.SECONDS), b.get(10, TimeUnit.SECONDS));
        }
    }

    @Test
    void concurrentRetriesHaveOneEffect() throws Exception {
        var receipts = race(() -> ledger.post("same", REQUEST), () -> ledger.post("same", REQUEST));
        assertEquals(receipts.getFirst(), receipts.getLast());
        verifyState(25, 175, 0, 1);
    }

    boolean spend(String key) {
        try {
            ledger.post(key, REQUEST);
            return true;
        } catch (Ledger.Rejected ex) {
            assertEquals("Insufficient balance", ex.getMessage());
            return false;
        }
    }

    @Test
    void preventsConcurrentOverspending() throws Exception {
        var results = race(() -> spend("a"), () -> spend("b"));
        assertNotEquals(results.getFirst(), results.getLast());
        verifyState(25, 175, 0, 1);
    }

    @Test
    void oppositeDirectionsConserveMoney() throws Exception {
        race(() -> ledger.post("a", REQUEST), () -> ledger.post("b", new Transfer(2, 1, 25)));
        verifyState(50, 150, 0, 2);
    }

    @Test
    void httpToKafkaWithStableEventIdentity() throws Exception {
        var response = http.perform(post("/transfers").header("Idempotency-Key", "one").contentType("application/json")
                .content(json.writeValueAsString(REQUEST))).andExpect(status().isOk()).andReturn();
        var id = json.readTree(response.getResponse().getContentAsString()).get("id").asText();
        var config = KafkaTestUtils.consumerProps("audit", "false", broker);
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            broker.consumeFromAnEmbeddedTopic(consumer, "transfers.v1");
            assertTrue(relay.publishNext());
            assertFalse(relay.publishNext());
            var message = KafkaTestUtils.getSingleRecord(consumer, "transfers.v1", Duration.ofSeconds(10));
            assertEquals(id, message.key());
            var data = json.readTree(message.value());
            assertEquals(id, data.get("eventId").asText());
            assertEquals(75, data.get("amountMinor").asInt());
            assertEquals("TRY", data.get("currency").asText());
        }
    }
}
