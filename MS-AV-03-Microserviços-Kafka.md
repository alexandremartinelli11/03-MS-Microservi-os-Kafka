## MS-AV-03-Microserviços-Kafka

### Sistema Gerenciamento Chamados

Imagine uma operadora de internet que recebe diariamente solicitações de seus clientes relacionadas a diferentes problemas.

Atualmente, a empresa possui dificuldades para organizar e direcionar essas solicitações aos setores responsáveis.

Os chamados podem estar relacionados a duas grandes categorias:

- Problemas técnicos: ausência de conexão, lentidão, instabilidade, problemas no roteador, entre outros.
- Problemas financeiros: faturas em aberto, pagamentos não reconhecidos, contestação de cobranças e segunda via de boletos.

A empresa deseja desenvolver uma solução baseada em arquitetura de microsserviços, na qual um serviço central seja responsável por receber os chamados e identificar o setor responsável pelo atendimento.

Após a triagem, cada chamado deverá ser encaminhado para uma fila específica, sendo processado por microsserviços independentes.

#### MS 1 — Atendimento e Triagem (ticket-service)

Esse será o ponto de entrada do sistema.

Ele recebe o chamado, registra em um banco de dados próprio, e encaminha para a fila **kafka** específica, isso é, dependendo da categoria:
- TECNICO -> fila `chamado-tecnico`
- FINANCEIRO -> fila `chamado-financeiro`

Para a fila deve ser encaminhado o **id** do chamado, **nome do cliente** e **descrição do problema**

Endpoints:

- POST /api/chamados - Abrir chamado
- GET /api/chamados/{id} - Consultar chamado
- GET /api/chamados - Listar chamados
- GET /api/chamados/{id}/historico - Consultar histórico

Definição do chamado:

- id: Identificador único do chamado
- nomeCliente: Nome do solicitante
- email: E-mail de contato
- telefone: Telefone de contato
- categoria: TECNICO ou FINANCEIRO
- descricao: Descrição do problema
- status: ABERTO ou FECHADO
- dataAbertura: Data de abertura

#### MS 2 — Atendimento Técnico (technical-service)

Responsável por consumir os chamados relacionados a problemas técnicos.

O microsserviço pode simular o encaminhamento para uma equipe técnica, sem precisar implementar efetivamente um sistema de ordens de serviço.

Quando uma mensagem chegar na fila `chamado-tecnico` o serviço deve persistir em base de dados local as informações conforme a *definição do chamado técnico* abaixo sendo que somente os três primeiros atributos terão os valores inicialmente definidos (os demais serão preenchidos posteriormente)

Endpoints:

- PUT /api/chamados/tecnico/{id} - Atualizar os dados do chamado
- GET /api/chamados/tecnico/{id} - Consultar chamado técnico
- GET /api/chamados/tecnico - Listar chamados técnicos

Definição do chamado técnico:

- id: Identificador único do chamado (mensagem criada na fila)
- nomeCliente: Nome do solicitante (mensagem criada na fila)
- descricao: Descrição do problema (mensagem criada na fila)
- tipoConexao: FIBRA, RADIO ou CABO
- velocidadeContratada: Velocidade contratada em Mbps
- velocidadeInformada: Velocidade percebida pelo cliente
- possuiSinal: Cliente informa se possui sinal
- enderecoInstalacao: Endereço de instalação
- necessitaVisita: Indica necessidade de visita técnica (`true` / `false`)

#### MS 3 — Atendimento Financeiro (financial-service)

Responsável por consumir chamados relacionados a questões financeiras.

Endpoints:

- PUT /api/chamados/financeiro/{id} - Atualizar os dados do chamado
- GET /api/chamados/financeiro/{id} - Consultar chamado técnico
- GET /api/chamados/financeiro - Listar chamados técnicos

Definição do chamado financeiro:

- id: Identificador único do chamado (mensagem criada na fila)
- nomeCliente: Nome do solicitante (mensagem criada na fila)
- descricao: Descrição do problema (mensagem criada na fila)
- numeroFatura: Identificação da fatura
- valorFatura: Valor da fatura
- dataVencimento: Data de vencimento
- dataPagamento: Data em que foi paga
- formaPagamento: PIX, BOLETO ou CARTAO

#### MS 4 — Spring Cloud Config Server (config-server)
Responsável por centralizar as configurações dos microsserviços.

Configurar um servidor que disponibilize as configurações dos demais serviços contendo:
- porta em que o serviço executa (`server.port`)
- Configurações para acesso ao **kafka**
- Configurações para acesso às bases de dados **H2** de cada serviço
