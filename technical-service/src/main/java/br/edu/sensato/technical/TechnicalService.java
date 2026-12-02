package br.edu.sensato.technical;

import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.PositiveOrZero;
import jakarta.validation.constraints.Size;
import java.math.BigDecimal;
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
class TechnicalService {

    private static final String SELECT_TICKETS = """
            SELECT id, nome_cliente, descricao,
                   tipo_conexao, velocidade_contratada, velocidade_informada, possui_sinal,
                   endereco_instalacao, necessita_visita
            FROM chamados_tecnicos
            """;

    private static final RowMapper<Ticket> TICKET_MAPPER = (row, index) -> {
        String tipoConexao = row.getString("tipo_conexao");
        return new Ticket(row.getObject("id", UUID.class), row.getString("nome_cliente"),
                row.getString("descricao"),
                tipoConexao == null ? null : ConnectionType.valueOf(tipoConexao),
                row.getObject("velocidade_contratada", Integer.class),
                row.getObject("velocidade_informada", BigDecimal.class),
                row.getObject("possui_sinal", Boolean.class),
                row.getString("endereco_instalacao"),
                row.getObject("necessita_visita", Boolean.class));
    };

    private final JdbcClient jdbc;
    private final Outbox outbox;
    private final ObjectMapper json;

    TechnicalService(JdbcClient jdbc, Outbox outbox, ObjectMapper json) {
        this.jdbc = jdbc;
        this.outbox = outbox;
        this.json = json;
    }

    @KafkaListener(topics = "chamado-tecnico")
    void receive(String payload) {
        var event = json.readValue(payload, OpenedEvent.class);
        try {
            jdbc.sql("""
                    INSERT INTO chamados_tecnicos (id, nome_cliente, descricao)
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
                UPDATE chamados_tecnicos
                SET tipo_conexao = :tipoConexao,
                    velocidade_contratada = :velocidadeContratada,
                    velocidade_informada = :velocidadeInformada,
                    possui_sinal = :possuiSinal,
                    endereco_instalacao = :enderecoInstalacao,
                    necessita_visita = :necessitaVisita
                WHERE id = :id
                """)
                .param("id", id)
                .param("tipoConexao", request.tipoConexao() == null ? null : request.tipoConexao().name())
                .param("velocidadeContratada", request.velocidadeContratada())
                .param("velocidadeInformada", request.velocidadeInformada())
                .param("possuiSinal", request.possuiSinal())
                .param("enderecoInstalacao", request.enderecoInstalacao())
                .param("necessitaVisita", request.necessitaVisita())
                .update();
        if (updated == 0) {
            throw notFound();
        }

        var event = new UpdatedEvent(UUID.randomUUID(), id, "TECNICO", OffsetDateTime.now(ZoneOffset.UTC));
        outbox.enqueue("chamado-atualizado", id, event);
        return find(id);
    }

    Ticket find(UUID id) {
        return jdbc.sql(SELECT_TICKETS + "WHERE id = :id")
                .param("id", id)
                .query(TICKET_MAPPER)
                .optional()
                .orElseThrow(TechnicalService::notFound);
    }

    List<Ticket> list() {
        return jdbc.sql(SELECT_TICKETS + "ORDER BY id").query(TICKET_MAPPER).list();
    }

    private static ResponseStatusException notFound() {
        return new ResponseStatusException(HttpStatus.NOT_FOUND, "Chamado técnico não encontrado");
    }

    enum ConnectionType { FIBRA, RADIO, CABO }

    record UpdateRequest(
            ConnectionType tipoConexao,
            @PositiveOrZero Integer velocidadeContratada,
            @PositiveOrZero @Digits(integer = 10, fraction = 3) BigDecimal velocidadeInformada,
            Boolean possuiSinal,
            @Size(max = 500) String enderecoInstalacao,
            Boolean necessitaVisita) {}

    record Ticket(UUID id, String nomeCliente, String descricao,
            ConnectionType tipoConexao, Integer velocidadeContratada, BigDecimal velocidadeInformada,
            Boolean possuiSinal, String enderecoInstalacao, Boolean necessitaVisita) {}

    private record OpenedEvent(UUID id, String nomeCliente, String descricao) {}

    private record UpdatedEvent(UUID eventoId, UUID chamadoId, String categoria, OffsetDateTime dataHora) {}
}
