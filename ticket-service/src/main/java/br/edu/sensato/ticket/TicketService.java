package br.edu.sensato.ticket;

import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.ObjectMapper;

@Service
class TicketService {

    private static final String TICKET_COLUMNS =
            "id, nome_cliente, email, telefone, categoria, descricao, status, data_abertura";
    private static final RowMapper<Ticket> TICKET_MAPPER = (row, index) -> new Ticket(
            row.getObject("id", UUID.class), row.getString("nome_cliente"), row.getString("email"),
            row.getString("telefone"), Category.valueOf(row.getString("categoria")), row.getString("descricao"),
            Status.valueOf(row.getString("status")), row.getObject("data_abertura", OffsetDateTime.class));

    private final JdbcClient jdbc;
    private final Outbox outbox;
    private final ObjectMapper json;

    TicketService(JdbcClient jdbc, Outbox outbox, ObjectMapper json) {
        this.jdbc = jdbc;
        this.outbox = outbox;
        this.json = json;
    }

    @Transactional
    public Ticket open(OpenRequest request) {
        UUID id = UUID.randomUUID();
        var openedAt = OffsetDateTime.now(ZoneOffset.UTC);

        jdbc.sql("""
                INSERT INTO chamados (id, nome_cliente, email, telefone, categoria, descricao, status, data_abertura)
                VALUES (:id, :name, :email, :phone, :category, :description, 'ABERTO', :openedAt)
                """)
                .param("id", id)
                .param("name", request.nomeCliente())
                .param("email", request.email())
                .param("phone", request.telefone())
                .param("category", request.categoria().name())
                .param("description", request.descricao())
                .param("openedAt", openedAt)
                .update();
        jdbc.sql("""
                INSERT INTO historico (evento_id, chamado_id, tipo, data_hora, categoria)
                VALUES (:eventId, :id, 'ABERTURA', :openedAt, :category)
                """)
                .param("eventId", UUID.randomUUID())
                .param("id", id)
                .param("openedAt", openedAt)
                .param("category", request.categoria().name())
                .update();

        outbox.enqueue(request.categoria().topic, id, new OpenedEvent(id, request.nomeCliente(), request.descricao()));
        return new Ticket(id, request.nomeCliente(), request.email(), request.telefone(), request.categoria(),
                request.descricao(), Status.ABERTO, openedAt);
    }

    Ticket find(UUID id) {
        return jdbc.sql("SELECT " + TICKET_COLUMNS + " FROM chamados WHERE id = :id")
                .param("id", id)
                .query(TICKET_MAPPER)
                .optional()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Chamado não encontrado"));
    }

    List<Ticket> list() {
        return jdbc.sql("SELECT " + TICKET_COLUMNS + " FROM chamados ORDER BY data_abertura, id")
                .query(TICKET_MAPPER)
                .list();
    }

    List<HistoryEntry> history(UUID id) {
        find(id);
        return jdbc.sql("""
                SELECT tipo, data_hora, categoria FROM historico
                WHERE chamado_id = :id ORDER BY data_hora, ordem
                """)
                .param("id", id)
                .query((row, index) -> new HistoryEntry(row.getString("tipo"),
                        row.getObject("data_hora", OffsetDateTime.class), Category.valueOf(row.getString("categoria"))))
                .list();
    }

    @KafkaListener(topics = "chamado-atualizado")
    void recordUpdate(String payload) {
        var event = json.readValue(payload, UpdatedEvent.class);
        try {
            jdbc.sql("""
                    INSERT INTO historico (evento_id, chamado_id, tipo, data_hora, categoria)
                    SELECT :eventId, id, 'ATUALIZACAO', :updatedAt, categoria
                    FROM chamados WHERE id = :ticketId AND categoria = :category
                    """)
                    .param("eventId", event.eventoId())
                    .param("updatedAt", event.dataHora())
                    .param("ticketId", event.chamadoId())
                    .param("category", event.categoria().name())
                    .update();
        } catch (DuplicateKeyException duplicate) {
            // O mesmo evento já foi registrado.
        }
    }

    enum Category {
        TECNICO("chamado-tecnico"),
        FINANCEIRO("chamado-financeiro");

        private final String topic;

        Category(String topic) {
            this.topic = topic;
        }
    }

    enum Status { ABERTO, FECHADO }

    record OpenRequest(
            @NotBlank @Size(max = 200) String nomeCliente,
            @NotBlank @Email @Size(max = 254) String email,
            @NotBlank @Size(max = 40) String telefone,
            @NotNull Category categoria,
            @NotBlank @Size(max = 4000) String descricao) {}

    record Ticket(UUID id, String nomeCliente, String email, String telefone, Category categoria,
            String descricao, Status status, OffsetDateTime dataAbertura) {}

    record HistoryEntry(String tipo, OffsetDateTime dataHora, Category categoria) {}

    private record OpenedEvent(UUID id, String nomeCliente, String descricao) {}

    private record UpdatedEvent(UUID eventoId, UUID chamadoId, Category categoria, OffsetDateTime dataHora) {}
}
