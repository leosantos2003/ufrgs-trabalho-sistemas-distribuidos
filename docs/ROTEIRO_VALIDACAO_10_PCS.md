# Roteiro de validação conclusiva com 10 PCs

Este roteiro produz uma evidência difícil de contestar na apresentação: ele
reproduz a topologia de **4 clientes e 6 servidores**, mantém tráfego durante
quedas e reinicializações, confere uma soma conhecida e prova continuidade
depois da eleição de um novo FE.

Nenhum teste isolado prova a ausência de todos os defeitos possíveis. Por
isso, considere o trabalho aprovado neste roteiro somente se **os três testes
abaixo passarem**, com os logs brutos preservados. Um timeout de cliente durante
uma falha é aceitável; duplicação, soma incorreta, processo encerrado ou
ausência de ACK final não são.

## 1. Topologia obrigatória

Use dez máquinas físicas distintas na mesma rede IPv4:

| Máquina | Papel inicial | IPv4 | Observação |
| --- | --- | --- | --- |
| S1 | FE inicial | preencher | Iniciar primeiro |
| S2 | RM 1 | preencher | Iniciar depois de S1 |
| S3 | RM 2 | preencher | Iniciar depois de S1 |
| S4 | RM 3 | preencher | Iniciar depois de S1 |
| S5 | RM 4 | preencher | Iniciar depois de S1 |
| S6 | RM 5 | preencher | Iniciar depois de S1 |
| C1 | Cliente 1 | preencher | Um único cliente nesse IP |
| C2 | Cliente 2 | preencher | Um único cliente nesse IP |
| C3 | Cliente 3 | preencher | Um único cliente nesse IP |
| C4 | Cliente 4 | preencher | Um único cliente nesse IP |

Não execute dois clientes no mesmo IP: a identidade de cliente no protocolo é
o IPv4. Também não substitua esta topologia por seis clientes e quatro
servidores; isso não testa o caso de cinco RMs, nem a queda de três deles.

Use a mesma porta em todos os nós. Nos exemplos, ela é **4000**.

## 2. Preparação e coleta de evidências

Faça esta preparação em todas as dez máquinas antes do primeiro teste.

1. Garanta que todas possuem exatamente a mesma versão do código. Registre o
   estado real dos arquivos, mesmo que haja alterações ainda não commitadas:

~~~bash
PORT=4000
CASE=10pcs-AAAA-MM-DD
EVID="evidencias/$CASE"
mkdir -p "$EVID"
{
  hostname
  date -Is
  python3 --version
  git rev-parse HEAD
  git status --short
  sha256sum servidor.py cliente.py protocol.py
} | tee "$EVID/metadados-$(hostname).txt"
make check
~~~

   Os três hashes devem ser iguais em todas as máquinas. Execute também
   **make test** em pelo menos uma delas antes de ir ao laboratório.

2. Registre os IPv4s reais com **ip -4 -br addr** e preencha a tabela acima.
   Confirme conectividade entre todos os servidores e clientes. A rede deve
   permitir UDP na porta 4000, broadcast de descoberta e multicast
   **239.0.0.1:6571**.

3. Salve a saída de cada servidor desde o início. Em S1, por exemplo:

~~~bash
python3 servidor.py "$PORT" 2>&1 | tee "$EVID/t1-servidor-s1.log"
~~~

   Use o nome de log correspondente em cada máquina e em cada teste. Para
   simular uma queda, use **kill -9** somente depois de conferir o PID exato
   exibido por:

~~~bash
pgrep -af 'python3 servidor.py 4000'
~~~

   Em seguida, execute manualmente **kill -9 PID_EXATO**. Não use Ctrl+C como
   falha: ele permite encerramento ordenado e não representa uma queda abrupta.

4. Cada teste começa com um cluster novo. Pare os processos do teste anterior,
   confirme os PIDs restantes manualmente e inicie novamente S1, depois
   S2--S6. Não envie valores até que a formação do grupo esteja completa.

### Formação esperada do grupo

Em S1, devem aparecer cinco entradas **FE RM_JOIN**, terminando com
**active_rms 5**. Em cada RM, a ordem relevante para a geração atual é:

~~~text
RM JOIN_REQUEST
RM SNAPSHOT_APPLIED
RM JOIN_ACTIVE
~~~

Somente depois de **RM JOIN_ACTIVE** aquele RM pode aplicar uma operação ou
votar. Guarde esta sequência nos logs, pois ela é a evidência da correção para
um RM que retorna no mesmo IP.

## 3. Teste 1 — quórum 3 de 5 sob concorrência

**Objetivo:** provar que quatro clientes independentes são atendidos
concorrentemente e que o FE confirma operações com maioria de cinco RMs.

1. Inicie S1 e aguarde que ele se anuncie como FE. Inicie S2, S3, S4, S5 e S6,
   um por vez. Aguarde o critério de formação acima.

2. Inicie simultaneamente os comandos a seguir, um em cada cliente. Ajuste
   EVID em cada PC para o diretório do caso.

~~~bash
# C1
seq 1 100 | python3 cliente.py "$PORT" 2>&1 | tee "$EVID/t1-cliente-c1.log"

# C2
seq 101 200 | python3 cliente.py "$PORT" 2>&1 | tee "$EVID/t1-cliente-c2.log"

# C3
seq 201 300 | python3 cliente.py "$PORT" 2>&1 | tee "$EVID/t1-cliente-c3.log"

# C4
seq 301 400 | python3 cliente.py "$PORT" 2>&1 | tee "$EVID/t1-cliente-c4.log"
~~~

3. Espere os quatro clientes terminarem. As entradas são exatamente os
   inteiros de 1 a 400, uma vez cada. Portanto, o resultado independente
   esperado é:

~~~text
num_reqs = 400
total_sum = 80200
~~~

4. A aprovação exige todos os itens abaixo:

   - S1 contém FE QUORUM com **num_reqs 400 total_sum 80200**;
   - há confirmações de quórum de três votos para um conjunto de cinco RMs,
     isto é, linhas equivalentes a **quorum 3/3 (expected_rms 5)**;
   - cada um dos cinco RMs contém RM APPLIED que chega a
     **num_reqs 400 total_sum 80200**;
   - o último ACK de cada cliente confirma sua centésima requisição;
   - não há duplicação nem conflito.

Esse primeiro teste separa um erro básico de replicação ou quórum de qualquer
efeito introduzido pelas falhas dos testes seguintes.

## 4. Teste 2 — queda de três RMs, reinício no mesmo IP e ACKs atrasados

**Objetivo:** reproduzir a situação mais próxima do teste do professor:
clientes enviam valores enquanto três dos cinco RMs caem e retornam. O teste
força várias gerações do mesmo RM para cobrir o caso que antes produzia
INVALID_RM_ACK.

Nesta implementação, depois de o FE detectar as três falhas, restam dois RMs
ativos e o quórum das operações pendentes é recalculado para 2/2. A detecção
leva aproximadamente 12 segundos; espere até 15 segundos antes de concluir
que uma falha não foi detectada.

1. Reinicie todo o cluster do zero e espere S1 com cinco RMs ativos.

2. Inicie estes quatro clientes quase ao mesmo tempo. O atraso de 0,15 s mantém
   tráfego por tempo suficiente para cruzar os timeouts de falha. C1 aguarda
   uma confirmação manual antes de enviar o valor-finalizador 1001.

~~~bash
# C1 — pressione Enter neste terminal somente quando a etapa 6 mandar.
(
  for value in $(seq 1 250); do
    printf '%s\n' "$value"
    sleep 0.15
  done
  printf '%s\n' 'C1 pronto para o valor-finalizador; aguarde a etapa 6.' >&2
  read -r _ </dev/tty
  printf '%s\n' 1001
) | python3 cliente.py "$PORT" 2>&1 | tee "$EVID/t2-cliente-c1.log"

# C2
(
  for value in $(seq 251 500); do
    printf '%s\n' "$value"
    sleep 0.15
  done
) | python3 cliente.py "$PORT" 2>&1 | tee "$EVID/t2-cliente-c2.log"

# C3
(
  for value in $(seq 501 750); do
    printf '%s\n' "$value"
    sleep 0.15
  done
) | python3 cliente.py "$PORT" 2>&1 | tee "$EVID/t2-cliente-c3.log"

# C4
(
  for value in $(seq 751 1000); do
    printf '%s\n' "$value"
    sleep 0.15
  done
) | python3 cliente.py "$PORT" 2>&1 | tee "$EVID/t2-cliente-c4.log"
~~~

3. Quando S1 já tiver confirmado algumas operações, derrube S2, S3 e S4 com
   intervalo de aproximadamente um segundo entre elas. Anote em um arquivo de
   eventos o horário, a máquina e o PID de cada queda.

4. Em S1, espere as três detecções FE RM_FAILURE e confirme que a última
   delas deixa **active_rms 2**. Enquanto os clientes continuam ativos, deve
   haver ao menos uma operação concluída com:

~~~text
quorum 2/2 (expected_rms 2)
~~~

   Retransmissões e TIMEOUT nos clientes podem ocorrer até a remoção das
   réplicas mortas. Eles só são aceitáveis se cada cliente continuar tentando
   e todos os valores receberem ACK ao final.

5. Reinicie S2 no **mesmo PC e mesmo IP**, salvando em um log novo:

~~~bash
python3 servidor.py "$PORT" 2>&1 | tee "$EVID/t2-servidor-s2-reinicio-1.log"
~~~

   Espere, nessa ordem, RM SNAPSHOT_APPLIED e RM JOIN_ACTIVE. Espere também S2
   aplicar pelo menos uma operação nova. Então derrube-o novamente com
   kill -9 e reinicie-o no mesmo IP, em outro arquivo de log. Repita essa
   queda e reinício uma segunda vez se o tempo permitir.

   Cada arquivo de reinício deve mostrar que o primeiro RM APPLIED da nova
   execução acontece **depois** de RM JOIN_ACTIVE. Essa é a prova observável
   de que a nova geração não votou antes de receber o snapshot e a autorização
   do FE.

6. Reinicie S3 e S4, um por vez, também nos IPs originais. Espere todos os
   cinco RMs ativos novamente no FE e espere RM JOIN_ACTIVE em cada log de
   retorno. Espere C2, C3 e C4 terminarem e C1 confirmar a requisição de valor
   250. Só então pressione Enter no terminal de C1 para liberar 1001.

7. O valor finalizador obriga todos os RMs que retornaram a processar uma
   operação posterior à sincronização. Como os clientes enviaram 1 a 1000 e
   C1 enviou ainda 1001, o estado final obrigatório é:

~~~text
num_reqs = 1001
total_sum = 501501
~~~

   Exija no log de S1 um FE QUORUM com esse estado e em **cada um dos cinco
   RMs** um RM APPLIED com o mesmo estado. O ACK de C1 para
   **id_req 251, value 1001** deve ter exatamente esses dois valores.

Uma entrega não passa neste teste se um RM for apenas reiniciado sem que haja
uma operação posterior à sua volta, pois nesse caso o snapshot sozinho não
prova que ele voltou a participar corretamente do quórum.

## 5. Teste 3 — queda do FE, sucessor indisponível e continuidade

**Objetivo:** provar a eleição em anel, o salto de sucessor morto, a
redescoberta do FE pelo cliente e a aceitação de operações novas depois da
promoção.

1. Reinicie o cluster do zero, com S1 como FE e S2--S6 como RMs. Aguarde os
   cinco RMs ativos.

2. Em C1, deixe um cliente interativo aberto:

~~~bash
python3 cliente.py "$PORT" 2>&1 | tee "$EVID/t3-cliente-c1.log"
~~~

   Envie 10 e espere o ACK:

~~~text
id_req 1 ... value 10 num_reqs 1 total_sum 10
~~~

3. Ordene os cinco IPs dos RMs numericamente e registre a ordem. Escolha um
   RM Q e o RM P que o precede no anel. Q deve ter um predecessor vivo P; a
   ideia é que P tente encaminhar o token a Q depois da queda do FE.

~~~bash
printf '%s\n' IP_S2 IP_S3 IP_S4 IP_S5 IP_S6 | sort -V
~~~

   Calcule também, antes da falha, qual é o maior IP entre os RMs que
   permanecerão vivos. Esse é o único IP aceitável como novo FE.

4. Derrube Q e, no máximo dois segundos depois, derrube S1 com kill -9.
   Não espere o detector remover Q da topologia; Q precisa ainda aparecer como
   sucessor quando a eleição começar.

5. Imediatamente no cliente C1, envie 20. Como C1 ainda conhece o FE morto,
   ele deve fazer timeouts, redescobrir o novo FE e retransmitir a mesma
   requisição id_req 2; não reinicie o cliente.

6. Espere a eleição. Os logs dos RMs devem conter evidências de:

~~~text
RM FE_FAILURE_DETECTED
RING ELECTION_...
RING SUCCESSOR_UNAVAILABLE
RING COORDINATOR_...
RING NEW_FRONTEND ... ip MAIOR_IP_RM_SOBREVIVENTE
~~~

   O ACK de C1 para o valor 20 precisa chegar a:

~~~text
id_req 2 ... value 20 num_reqs 2 total_sum 30
~~~

7. Depois da eleição, em C2 inicie um cliente novo e envie uma operação
   realmente nova:

~~~bash
printf '30\n' | python3 cliente.py "$PORT" 2>&1 | tee "$EVID/t3-cliente-c2.log"
~~~

   O ACK deve ser **num_reqs 3 total_sum 60**. Esta etapa é obrigatória: uma
   eleição sem requisição posterior não demonstra que o novo FE atende
   clientes.

8. Reinicie Q e o antigo FE S1, cada qual no seu IP original. Ambos devem
   descobrir o novo FE, receber snapshot com estado 3 / 60 e registrar
   RM JOIN_ACTIVE. Quando os cinco RMs estiverem ativos novamente, envie 40
   no cliente C1, que continua com o mesmo processo:

~~~text
40
~~~

   O ACK de C1 deve ser id_req 3, num_reqs 4 e total_sum 100. Exija o mesmo
   estado final em todos os RMs ativos. Assim o teste também comprova que o
   antigo FE retornou como RM e convergiu para o estado pós-failover.

## 6. Auditoria objetiva dos logs

Depois de copiar os logs de todas as máquinas para um único diretório de
evidências, execute verificações objetivas. Adapte o caminho de cada caso.

~~~bash
# Estado final do teste 1
rg -n 'FE QUORUM .*num_reqs 400 total_sum 80200' "$EVID"
rg -n 'RM APPLIED .*num_reqs 400 total_sum 80200' "$EVID"

# Remoção de três RMs, quórum reduzido e estado final do teste 2
rg -n 'FE RM_FAILURE .*active_rms 2' "$EVID"
rg -n 'quorum 2/2 \(expected_rms 2\)' "$EVID"
rg -n 'FE QUORUM .*num_reqs 1001 total_sum 501501' "$EVID"
rg -n 'RM APPLIED .*num_reqs 1001 total_sum 501501' "$EVID"
rg -n 'id_req 251 value 1001 num_reqs 1001 total_sum 501501' "$EVID"

# Eleição e continuidade do teste 3
rg -n 'RING SUCCESSOR_UNAVAILABLE' "$EVID"
rg -n 'RING NEW_FRONTEND .*ip IP_ESPERADO' "$EVID"
rg -n 'id_req 2 .*value 20 num_reqs 2 total_sum 30' "$EVID"
rg -n 'value 30 num_reqs 3 total_sum 60' "$EVID"
rg -n 'value 40 num_reqs 4 total_sum 100' "$EVID"
~~~

Também faça uma busca de marcadores proibidos. A ausência de INVALID_RM_ACK por
si só não basta, porque um pacote UDP atrasado pode ou não ocorrer em uma
execução específica; ela precisa vir acompanhada das checagens de estado e de
ordem de reintegração feitas acima.

~~~bash
if rg -n 'INVALID_RM_ACK|Traceback|FE CONFLICT|RM CONFLICT|RM INVALID|FE NO_REPLICAS|FE QUORUM_UNAVAILABLE' "$EVID"; then
  echo 'FALHOU: existe marcador de erro a investigar.'
else
  echo 'OK: nenhum marcador proibido encontrado.'
fi
~~~

Para cada arquivo de reinício, confira visualmente a ordem abaixo, usando os
próprios números de linha do rg:

~~~bash
rg -n 'RM JOIN_REQUEST|RM SNAPSHOT_APPLIED|RM JOIN_ACTIVE|RM APPLIED' \
  "$EVID/t2-servidor-s2-reinicio-"*.log
~~~

Não aceite um RM APPLIED pertencente à nova execução antes de RM JOIN_ACTIVE.

## 7. Material a entregar ou levar à apresentação

Preserve, sem editar:

- todos os logs de servidor e cliente dos três testes;
- a tabela de IPs, horários e PIDs derrubados;
- os arquivos metadados com hash, versão do Python e revisão do código;
- uma tabela de resultado como a abaixo, preenchida com os valores observados;
- os comandos de auditoria e suas saídas.

| Teste | Entradas | Estado esperado | Estado observado no FE | Estado observado nos RMs | Resultado |
| --- | ---: | --- | --- | --- | --- |
| T1 | 1..400 | 400 / 80200 | preencher | preencher | preencher |
| T2 | 1..1001 | 1001 / 501501 | preencher | preencher | preencher |
| T3 | 10, 20, 30, 40 | 4 / 100 | preencher | preencher | preencher |

O conjunto só é conclusivo se a topologia tiver de fato quatro clientes e seis
servidores, todos os estados finais coincidirem e cada uma das transições
críticas tiver a evidência indicada no log.
