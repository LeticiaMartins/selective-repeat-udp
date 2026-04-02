# Protocolo de Repetição Seletiva sobre UDP

Implementação do protocolo **Selective Repeat (SR)** sobre UDP em Java puro, desenvolvida como projeto da disciplina de **Redes de Computadores**.

O projeto simula uma camada de transporte confiável sobre o protocolo UDP (que é intrinsecamente não confiável) implementando controle de fluxo via janela deslizante, retransmissão seletiva por timeout individual e tratamento de todas as condições de rede relevantes.

---

## Estrutura do projeto

```
.
├── Sender.java             # Transmissor: janela SR, timers, threads de envio
├── Receiver.java           # Receptor: buffer fora de ordem, entrega sequencial
└── SegmentoConfiavel.java  # Pacote serializado trocado entre Sender e Receiver
```

---

## Arquitetura

### Classe `SegmentoConfiavel`

Representa o pacote trocado entre Sender e Receiver. Implementa `Serializable` para transmissão via UDP.

| Atributo    | Tipo      | Descrição |
|-------------|-----------|-----------|
| `id`        | `int`     | Número de sequência do pacote (representa o pacote inteiro, não um byte como no TCP) |
| `mensagem`  | `String`  | Payload da mensagem; vazio em ACKs |
| `ack`       | `boolean` | `true` = ACK (Receiver → Sender); `false` = dado (Sender → Receiver) |
| `tipoEnvio` | `String`  | Condição de rede simulada: `"normal"`, `"lento"`, `"perda"`, `"fora de ordem"`, `"duplicada"` |

### Threads no Sender

| Thread | Função |
|--------|--------|
| `InputThread` | Lê mensagens e opções do teclado; deposita na `filaEnvio` (BlockingQueue) |
| `SendLoopThread` | Consome a fila e verifica espaço na janela SR antes de despachar |
| `SendThread` | Executa o envio de cada pacote conforme o tipo escolhido (pode dormir sem bloquear o loop) |
| `AckReceiverThread` | Aguarda ACKs em loop bloqueante; cancela timers e avança a `sendBase` |

### Thread no Receiver

| Thread | Função |
|--------|--------|
| `ReceiveThread` | Recebe pacotes UDP; classifica como duplicata, em ordem ou fora de ordem; envia ACK |

### Diagrama de paralelismo

```
SENDER
┌─────────────────┐  filaEnvio  ┌──────────────────┐   SendThread(s)
│  InputThread    │ ──────────▶ │  SendLoopThread  │ ─────────────▶ UDP
│  (teclado)      │             │  (janela SR)     │
└─────────────────┘             └──────────────────┘
                                         ▲
┌─────────────────┐                      │ avança sendBase
│ AckReceiverThread│ ◀── UDP (ACKs) ─────┘
└─────────────────┘

RECEIVER
┌─────────────────┐
│  ReceiveThread  │ ◀── UDP (dados) → classifica → ACK de volta
└─────────────────┘
```

---

## Parâmetros do protocolo

| Parâmetro | Valor | Descrição |
|-----------|-------|-----------|
| `WINDOW_SIZE` | 4 | Máximo de pacotes sem ACK simultaneamente |
| `TIMEOUT_MS` | 3000 ms | Prazo para receber ACK antes de retransmitir |
| `SLOW_DELAY_MS` | 5000 ms | Atraso do envio lento (> timeout → força retransmissão) |
| `OUT_ORDER_DELAY` | 2500 ms | Atraso do envio fora de ordem (< timeout → sem retransmissão) |

---

## Como executar (teste local)

### Pré-requisitos

- Java JDK 8 ou superior
- Os três arquivos `.java` na mesma pasta

### 1. Compilar

```bash
javac SegmentoConfiavel.java Receiver.java Sender.java
```

### 2. Terminal 1 — Receiver (inicie primeiro)

```bash
java Receiver
# Pressione Enter para aceitar os defaults:
# IP do receiver  [127.0.0.1] → Enter
# Porta           [9876]      → Enter
```

### 3. Terminal 2 — Sender

```bash
java Sender
# IP do receiver  [127.0.0.1] → Enter
# Porta receiver  [9876]      → Enter
# Porta do sender [9875]      → Enter
```

---

## Testes e saídas esperadas

### Teste 1 — Envio Normal

```
# Sender:
Digite a mensagem: oi
Escolha uma opção: 1

Saída Sender:   Mensagem "oi" enviada como normal com id 0
                Mensagem id 0 recebida pelo receiver.

Saída Receiver: Mensagem id 0 recebida na ordem, entregando para a camada de aplicacao.
```

### Teste 2 — Envio com Perda

O pacote não é enviado; o timer de 3s dispara e retransmite automaticamente.

```
# Sender:
Digite a mensagem: hello
Escolha uma opção: 3   ← perda

Saída Sender:   Mensagem "hello" enviada como perda com id 1
                Mensagem id 1 deu timeout, reenviando.
                Mensagem id 1 recebida pelo receiver.

Saída Receiver: Mensagem id 1 recebida na ordem, entregando para a camada de aplicacao.
```

### Teste 3 — Envio Lento

O timer (3s) dispara antes do envio lento (5s). A retransmissão chega primeiro; o original tardio é detectado como duplicata.

```
# Sender:
Digite a mensagem: mundo
Escolha uma opção: 2   ← lento

Saída Sender:   Mensagem "mundo" enviada como lento com id 2
                Mensagem id 2 deu timeout, reenviando.
                Mensagem id 2 recebida pelo receiver.

Saída Receiver: Mensagem id 2 recebida na ordem, entregando para a camada de aplicacao.
                Mensagem id 2 recebida de forma duplicada
```

### Teste 4 — Fora de Ordem

Envie dois pacotes rapidamente: o primeiro como "fora de ordem" e o segundo como "normal". O segundo chegará antes ao Receiver.

```
Saída Receiver: Mensagem id 4 recebida fora de ordem, ainda nao recebidos os identificadores [3]
                Mensagem id 3 recebida na ordem, entregando para a camada de aplicacao.
                Mensagem id 4 recebida na ordem, entregando para a camada de aplicacao.
```

> O Receiver armazena o pacote adiantado no `receiveBuffer` e entrega ambos em sequência quando o atrasado chega — comportamento exclusivo do SR (o Go-Back-N descartaria o pacote adiantado).

### Teste 5 — Envio Duplicado

```
# Sender:
Digite a mensagem: teste
Escolha uma opção: 5   ← duplicada

Saída Receiver: Mensagem id 5 recebida na ordem, entregando para a camada de aplicacao.
                Mensagem id 5 recebida de forma duplicada
```

---

## Teste remoto (WAN)

Para executar entre máquinas em redes diferentes, use a versão estendida do `Receiver.java` que exibe IP público e localização geográfica automaticamente via [ip-api.com](http://ip-api.com).

### Liberar porta no firewall do Receiver

**Linux:**
```bash
sudo ufw allow 9876/udp
```

**Windows (PowerShell como Administrador):**
```powershell
netsh advfirewall firewall add rule name="Receiver UDP 9876" protocol=UDP dir=in localport=9876 action=allow
```

> Se o Receiver estiver atrás de NAT, configure também **port forwarding** no roteador: UDP porta 9876 → IP interno do Receiver.

### Executar o Receiver (Máquina A)

```bash
java Receiver
# Digite o IP do receiver: 0.0.0.0   ← aceita conexões em todas as interfaces
# Porta: Enter
```

### Executar o Sender (Máquina B)

```bash
java Sender
# Digite o IP do receiver: <IP público exibido pela Máquina A>
# Porta: Enter
```

---

## Funcionalidades implementadas

| ID | Funcionalidade |
|----|---------------|
| F2 | Detecção de pacotes perdidos via timer individual por pacote; retransmissão automática |
| F3 | Tratamento de pacotes fora de ordem: buffering no Receiver e entrega sequencial em cascata |
| F4 | Detecção de pacotes duplicados via `receivedIds` e comparação com `expectedSeqNum` |
| F5 | Envio lento: atraso > timeout força retransmissão; original tardio descartado como duplicata |
| F6 | `sendBuffer` (Sender) e `receiveBuffer` (Receiver) para retransmissão e entrega ordenada |
| F7 | Impressão de informações no console conforme especificação |
| F8 | Inicialização interativa via teclado com valores default |

---

## Referências

| Recurso | Link |
|---------|------|
| Programação UDP em Java — Baeldung | https://www.baeldung.com/udp-in-java |
| DatagramSockets — GeeksForGeeks | https://www.geeksforgeeks.org/working-udp-datagramsockets-java |
| Tutorial oficial Java — Datagrams | https://docs.oracle.com/javase/tutorial/networking/datagrams/index.html |
| Multithreading em Java — TutorialsPoint | https://www.tutorialspoint.com/java/java_multithreading.htm |
| ScheduledExecutorService — Java Docs | https://docs.oracle.com/javase/8/docs/api/java/util/concurrent/ScheduledExecutorService.html |
| BlockingQueue — Java Docs | https://docs.oracle.com/javase/8/docs/api/java/util/concurrent/BlockingQueue.html |

---

## Autora

**Leticia Martins Bandeira Pascale**
Disciplina: Redes de Computadores
