package br.edu.sensato.financial;

import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
class Outbox {

    private static final Logger LOGGER = LoggerFactory.getLogger(Outbox.class);
    private final JdbcClient jdbc;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper json;

    Outbox(JdbcClient jdbc, KafkaTemplate<String, String> kafka, ObjectMapper json) {
        this.jdbc = jdbc;
        this.kafka = kafka;
        this.json = json;
    }

    void enqueue(String topic, UUID ticketId, Object event) {
        jdbc.sql("INSERT INTO outbox (topico, chave, conteudo) VALUES (:topic, :key, :payload)")
                .param("topic", topic)
                .param("key", ticketId.toString())
                .param("payload", json.writeValueAsString(event))
                .update();
    }

    @Scheduled(fixedDelay = 2_000)
    void publishPending() {
        var pending = jdbc.sql("SELECT id, topico, chave, conteudo FROM outbox ORDER BY id LIMIT 20")
                .query((row, index) -> new Message(row.getLong("id"), row.getString("topico"),
                        row.getString("chave"), row.getString("conteudo")))
                .list();

        for (Message message : pending) {
            try {
                kafka.send(message.topic(), message.key(), message.payload()).get(6, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            } catch (ExecutionException | TimeoutException | RuntimeException failure) {
                LOGGER.warn("Publicação pendente na outbox, mensagem {}: {}", message.id(), failure.getMessage());
                return;
            }

            jdbc.sql("DELETE FROM outbox WHERE id = :id").param("id", message.id()).update();
        }
    }

    private record Message(long id, String topic, String key, String payload) {}
}
