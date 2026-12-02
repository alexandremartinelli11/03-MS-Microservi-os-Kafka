package br.edu.sensato.financial;

import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.PositiveOrZero;
import jakarta.validation.constraints.Size;
import java.math.BigDecimal;
import java.time.LocalDate;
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
class FinancialService {

    private static final String SELECT_TICKETS = """
            SELECT id, nome_cliente, descricao,
                   numero_fatura, valor_fatura, data_vencimento,
                   data_pagamento, forma_pagamento
            FROM chamados_financeiros
            """;

    private static final RowMapper<Ticket> TICKET_MAPPER = (row, index) -> {
        String formaPagamento = row.getString("forma_pagamento");
        return new Ticket(row.getObject("id", UUID.class), row.getString("nome_cliente"),
                row.getString("descricao"),
                row.getString("numero_fatura"),
                row.getObject("valor_fatura", BigDecimal.class),
                row.getObject("data_vencimento", LocalDate.class),
                row.getObject("data_pagamento", LocalDate.class),
                formaPagamento == null ? null : PaymentMethod.valueOf(formaPagamento));
    };

    private final JdbcClient jdbc;
    private final Outbox outbox;
    private final ObjectMapper json;

    FinancialService(JdbcClient jdbc, Outbox outbox, ObjectMapper json) {
        this.jdbc = jdbc;
        this.outbox = outbox;
        this.json = json;
    }

    @KafkaListener(topics = "chamado-financeiro")
    void receive(String payload) {
        var event = json.readValue(payload, OpenedEvent.class);
        try {
            jdbc.sql("""
                    INSERT INTO chamados_financeiros (id, nome_cliente, descricao)
                    VALUES (:id, :name, :description)
                    """)
                    .param("id", event.id())
                    .param("name", event.nomeCliente())
                    .param("description", event.descricao())
                    .update();
        } catch (DuplicateKeyException duplicate) {
            // Preserva os dados já preenchidos pelo setor quando o Kafka reentrega a abertura.
        }
    }

    @Transactional
    public Ticket update(UUID id, UpdateRequest request) {
        int updated = jdbc.sql("""
                UPDATE chamados_financeiros
                SET numero_fatura = :numeroFatura,
                    valor_fatura = :valorFatura,
                    data_vencimento = :dataVencimento,
                    data_pagamento = :dataPagamento,
                    forma_pagamento = :formaPagamento
                WHERE id = :id
                """)
                .param("id", id)
                .param("numeroFatura", request.numeroFatura())
                .param("valorFatura", request.valorFatura())
                .param("dataVencimento", request.dataVencimento())
                .param("dataPagamento", request.dataPagamento())
                .param("formaPagamento", request.formaPagamento() == null ? null : request.formaPagamento().name())
                .update();
        if (updated == 0) {
            throw notFound();
        }

        var event = new UpdatedEvent(UUID.randomUUID(), id, "FINANCEIRO", OffsetDateTime.now(ZoneOffset.UTC));
        outbox.enqueue("chamado-atualizado", id, event);
        return find(id);
    }

    Ticket find(UUID id) {
        return jdbc.sql(SELECT_TICKETS + "WHERE id = :id")
                .param("id", id)
                .query(TICKET_MAPPER)
                .optional()
                .orElseThrow(FinancialService::notFound);
    }

    List<Ticket> list() {
        return jdbc.sql(SELECT_TICKETS + "ORDER BY id").query(TICKET_MAPPER).list();
    }

    private static ResponseStatusException notFound() {
        return new ResponseStatusException(HttpStatus.NOT_FOUND, "Chamado financeiro não encontrado");
    }

    enum PaymentMethod { PIX, BOLETO, CARTAO }

    record UpdateRequest(
            @Size(max = 120) String numeroFatura,
            @PositiveOrZero @Digits(integer = 12, fraction = 2) BigDecimal valorFatura,
            LocalDate dataVencimento,
            LocalDate dataPagamento,
            PaymentMethod formaPagamento) {}

    record Ticket(UUID id, String nomeCliente, String descricao,
            String numeroFatura, BigDecimal valorFatura, LocalDate dataVencimento,
            LocalDate dataPagamento, PaymentMethod formaPagamento) {}

    private record OpenedEvent(UUID id, String nomeCliente, String descricao) {}

    private record UpdatedEvent(UUID eventoId, UUID chamadoId, String categoria, OffsetDateTime dataHora) {}
}
