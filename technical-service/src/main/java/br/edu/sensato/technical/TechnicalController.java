package br.edu.sensato.technical;

import jakarta.validation.Valid;
import java.util.List;
import java.util.UUID;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/chamados/tecnico")
class TechnicalController {

    private final TechnicalService tickets;

    TechnicalController(TechnicalService tickets) {
        this.tickets = tickets;
    }

    @PutMapping("/{id}")
    TechnicalService.Ticket update(@PathVariable UUID id, @RequestBody @Valid TechnicalService.UpdateRequest request) {
        return tickets.update(id, request);
    }

    @GetMapping("/{id}")
    TechnicalService.Ticket find(@PathVariable UUID id) {
        return tickets.find(id);
    }

    @GetMapping
    List<TechnicalService.Ticket> list() {
        return tickets.list();
    }
}
