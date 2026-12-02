# Sistema de gerenciamento de chamados

Implementação da [atividade de Microsserviços e Kafka](MS-AV-03-Microserviços-Kafka.md). A triagem registra a abertura e envia ao tópico da categoria apenas o ID, o nome do cliente e a descrição. O serviço do setor recebe o chamado pelo Kafka e grava os três campos no próprio H2. Após um `PUT`, o setor envia um evento ao tópico `chamado-atualizado`, e a triagem registra a atualização no histórico.

| Serviço | Porta | Responsabilidade |
| --- | --- | --- |
| `config-server` | 8888 | Fornece configurações de portas, Kafka e H2 pelo perfil `native` |
| `ticket-service` | 8080 | Abre e consulta chamados, e mantém o histórico |
| `technical-service` | 8081 | Atende chamados do tópico `chamado-tecnico` |
| `financial-service` | 8082 | Atende chamados do tópico `chamado-financeiro` |

A abertura retorna `201 Created` com o cabeçalho `Location` e o chamado no corpo. Os IDs são UUIDs. O `PUT` substitui os campos do setor. Campos do setor omitidos ficam nulos e o chamado permanece `ABERTO`. O histórico mostra tipo, data e hora em UTC e categoria, da abertura até as atualizações. Um ID válido que não existe retorna `404`.

As gravações e as mensagens pendentes entram na mesma transação do H2. Cada serviço tenta publicar sua outbox periodicamente e remove a mensagem após a confirmação do Kafka. O setor preserva os dados preenchidos quando recebe a mesma abertura novamente. A triagem registra cada evento de atualização uma vez pelo ID do evento.

## Como executar

No Windows, use PowerShell, um JDK 17 ou superior e Docker com Compose. Na raiz do projeto, suba o Kafka e compile os quatro módulos.

```powershell
docker compose up -d --wait kafka
.\mvnw.cmd verify
```

Em terminais separados, a partir da raiz, inicie o Config Server primeiro. Quando a consulta à configuração responder, inicie os outros três serviços.

```powershell
java -jar config-server/target/config-server-1.0.0-SNAPSHOT.jar
```

```powershell
Invoke-RestMethod http://localhost:8888/ticket-service/default
```

```powershell
java -jar ticket-service/target/ticket-service-1.0.0-SNAPSHOT.jar
java -jar technical-service/target/technical-service-1.0.0-SNAPSHOT.jar
java -jar financial-service/target/financial-service-1.0.0-SNAPSHOT.jar
```

Com esses comandos, os três arquivos H2 ficam em `./data`. Os clientes buscam as configurações no Config Server, em `http://localhost:8888`. Para execução local com outros endereços ou diretório de dados, defina `CONFIG_SERVER_URL`, `KAFKA_BOOTSTRAP_SERVERS` ou `CHAMADOS_DATA_DIR` no ambiente dos respectivos clientes. Em Linux e macOS, use `sh ./mvnw verify`.

## Como demonstrar

Abra um chamado de cada categoria pela triagem.

```powershell
$triagem = 'http://localhost:8080/api/chamados'
$tecnico = 'http://localhost:8081/api/chamados/tecnico'
$financeiro = 'http://localhost:8082/api/chamados/financeiro'

$dados = @{
    nomeCliente = 'Ana Souza'
    email = 'ana@example.com'
    telefone = '11999990000'
    categoria = 'TECNICO'
    descricao = 'Conexão instável'
}
$chamadoTecnico = Invoke-RestMethod $triagem -Method Post -ContentType 'application/json' -Body ($dados | ConvertTo-Json)

$dados.categoria = 'FINANCEIRO'
$dados.descricao = 'Pagamento ainda não reconhecido'
$chamadoFinanceiro = Invoke-RestMethod $triagem -Method Post -ContentType 'application/json' -Body ($dados | ConvertTo-Json)
```

Consulte os setores. Como o encaminhamento é assíncrono, repita a consulta se ela retornar `404` logo após a abertura. Na primeira consulta bem-sucedida, só o ID, o nome e a descrição estarão preenchidos.

```powershell
Invoke-RestMethod "$tecnico/$($chamadoTecnico.id)"
Invoke-RestMethod "$financeiro/$($chamadoFinanceiro.id)"
```

Atualize os dados dos dois chamados.

```powershell
$dadosTecnicos = @{
    tipoConexao = 'FIBRA'
    velocidadeContratada = 500
    velocidadeInformada = 85.5
    possuiSinal = $true
    enderecoInstalacao = 'Rua das Flores, 10'
    necessitaVisita = $false
}
Invoke-RestMethod "$tecnico/$($chamadoTecnico.id)" -Method Put -ContentType 'application/json' -Body ($dadosTecnicos | ConvertTo-Json)

$dadosFinanceiros = @{
    numeroFatura = 'F-2026-001'
    valorFatura = 119.90
    dataVencimento = '2026-12-10'
    dataPagamento = '2026-12-01'
    formaPagamento = 'PIX'
}
Invoke-RestMethod "$financeiro/$($chamadoFinanceiro.id)" -Method Put -ContentType 'application/json' -Body ($dadosFinanceiros | ConvertTo-Json)
```

Consulte o histórico dos dois IDs. Cada histórico começa com `ABERTURA` e ganha uma entrada `ATUALIZACAO` assim que a triagem consumir o evento.

```powershell
Invoke-RestMethod "$triagem/$($chamadoTecnico.id)/historico"
Invoke-RestMethod "$triagem/$($chamadoFinanceiro.id)/historico"
```

### Endpoints

| Porta | Método | Rota |
| --- | --- | --- |
| 8080 | POST | `/api/chamados` |
| 8080 | GET | `/api/chamados` |
| 8080 | GET | `/api/chamados/{id}` |
| 8080 | GET | `/api/chamados/{id}/historico` |
| 8081 | GET | `/api/chamados/tecnico` |
| 8081 | GET, PUT | `/api/chamados/tecnico/{id}` |
| 8082 | GET | `/api/chamados/financeiro` |
| 8082 | GET, PUT | `/api/chamados/financeiro/{id}` |

Para encerrar a demonstração, interrompa os processos Java com `Ctrl+C` e rode `docker compose down`. Os bancos H2 e o volume do Kafka são preservados.
