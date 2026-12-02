package br.edu.sensato.ticket;

import jakarta.validation.Valid;
import java.util.List;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.util.UriComponentsBuilder;

@RestController
@RequestMapping("/api/chamados")
class TicketController {

    private final TicketService tickets;

    TicketController(TicketService tickets) {
        this.tickets = tickets;
    }

    @PostMapping
    ResponseEntity<TicketService.Ticket> open(@RequestBody @Valid TicketService.OpenRequest request,
            UriComponentsBuilder uri) {
        var ticket = tickets.open(request);
        var location = uri.path("/api/chamados/{id}").buildAndExpand(ticket.id()).toUri();
        return ResponseEntity.created(location).body(ticket);
    }

    @GetMapping("/{id}")
    TicketService.Ticket find(@PathVariable UUID id) {
        return tickets.find(id);
    }

    @GetMapping
    List<TicketService.Ticket> list() {
        return tickets.list();
    }

    @GetMapping("/{id}/historico")
    List<TicketService.HistoryEntry> history(@PathVariable UUID id) {
        return tickets.history(id);
    }
}
