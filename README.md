# Serviço distribuído de soma

Implementação em Python 3 de um serviço UDP de soma com replicação ativa,
quórum e eleição de líder pelo algoritmo do anel.

## Arquitetura

- Clientes descobrem o front-end (FE) e usam stop-and-wait por `id_req`.
- O FE atribui um `seq_id`, dissemina a operação por multicast e só responde
  após obter uma maioria de resultados concordantes dos replica managers (RMs)
  ativos. Um FE inicial aguarda pelo menos um RM; um FE promovido pode
  continuar sozinho quando não há operação anterior pendente.
- Cada RM reordena operações, descarta duplicatas, mantém seu acumulador e uma
  cópia do último ACK de cada cliente.
- Um RM que entra ou reinicia no mesmo IP recebe snapshot e só começa a votar
  após uma autorização do FE vinculada à nova geração do processo; ACKs de uma
  execução anterior não voltam a entrar no quórum.
- Cada heartbeat informa a próxima sequência esperada pelo RM. O FE reenvia
  operações ausentes e, quando elas já saíram do histórico, sincroniza o RM
  novamente por snapshot. Cada confirmação identifica o snapshot recebido.
- Na queda do FE, os RMs executam um anel unidirecional. O maior IPv4 vence,
  assume o papel de FE e preserva o acumulador, `seq_id` e estado dos clientes.

## Requisitos

- Linux
- Python 3.10 ou posterior; não há dependências externas
- Uma porta UDP de serviço livre nos servidores, por exemplo `4000`, e a
  porta UDP `6571` para recebimento de multicast pelos RMs
- Rede local que permita broadcast e multicast UDP/IPv4 entre os participantes
- Todos os servidores devem executar a mesma versão: os formatos dos
  heartbeats e das mensagens de sincronização foram atualizados.

## Comandos

```bash
make check            # valida sintaxe
make test             # executa testes da Parte 2 em loopback
make server PORT=4000 # inicia um servidor
make client PORT=4000 # inicia um cliente
```

Também é possível executar diretamente:

```bash
python3 servidor.py 4000
python3 cliente.py 4000
```

Após a mensagem `server_addr`, digite um inteiro positivo por linha. O cliente
também aceita entrada de arquivo, por exemplo:

```bash
python3 cliente.py 4000 < docs/N1_1000000_NUM_ALEATORIOS.txt
```

Os valores e o acumulador usam inteiros sem sinal de 64 bits. Cada cliente é
identificado pelo endereço IPv4, portanto clientes simultâneos devem usar IPs
distintos.

O servidor não aceita IP como argumento nem por arquivo de configuração: ele
obtém automaticamente seu endereço IPv4 a partir da rota de rede. Os testes
automatizados associam instâncias diretamente a `127.0.0.1`, `127.0.0.2`,
etc.; para a execução normal, use estações com IPs distintos e confirme que
a rota seleciona a interface da rede de teste.

## Demonstração sugerida

1. Inicie três servidores na mesma porta. O primeiro vira FE; os demais
   descobrem o FE, recebem snapshot e entram como RMs.
2. Inicie um ou mais clientes e envie inteiros positivos.
3. Encerre um RM: o FE registra a falha e recalcula a topologia/quórum, sem
   eleição.
4. Encerre abruptamente o FE: os RMs registram `FE_FAILURE_DETECTED`, mensagens
   `RING`, a proclamação `NEW_FRONTEND` e o maior IP assume o serviço.
5. Mantenha o cliente ativo: depois dos timeouts ele redescobre o novo FE e
   reenvia a mesma requisição pendente, sem duplicar a soma.

Os logs `RING ELECTION_*`, `RING SUCCESSOR_UNAVAILABLE` e
`RING COORDINATOR_*` foram mantidos deliberadamente detalhados para a
apresentação e rastreabilidade da eleição.

## Arquivos

- `protocol.py`: mensagens binárias UDP, snapshots e tokens do anel.
- `servidor.py`: FE, RM, replicação ativa, quórum, heartbeat e eleição.
- `cliente.py`: descoberta e cliente confiável stop-and-wait.
- `tests/test_part2.py`: testes de failover, eleição e recuperação de réplicas.
- `docs/RELATORIO_PARTE_2.md`: roteiro factual do relatório da Parte 2.
