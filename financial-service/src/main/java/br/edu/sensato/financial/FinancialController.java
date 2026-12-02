package br.edu.sensato.financial;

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
@RequestMapping("/api/chamados/financeiro")
class FinancialController {

    private final FinancialService tickets;

    FinancialController(FinancialService tickets) {
        this.tickets = tickets;
    }

    @PutMapping("/{id}")
    FinancialService.Ticket update(@PathVariable UUID id, @RequestBody @Valid FinancialService.UpdateRequest request) {
        return tickets.update(id, request);
    }

    @GetMapping("/{id}")
    FinancialService.Ticket find(@PathVariable UUID id) {
        return tickets.find(id);
    }

    @GetMapping
    List<FinancialService.Ticket> list() {
        return tickets.list();
    }
}
