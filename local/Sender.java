import java.io.*;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.util.Map;
import java.util.Scanner;
import java.util.concurrent.*;

/**
 * Sender: implementa o lado transmissor do protocolo de Repetição Seletiva sobre UDP.
 *
 * Paralelismo real: InputThread lê do teclado e deposita numa BlockingQueue.
 * SendLoopThread consome a fila e envia, respeitando a janela SR.
 * Dessa forma múltiplos pacotes podem estar em voo ao mesmo tempo.
 *
 * Funcionalidades (comentários [Fx]):
 * - [F2] Tratamento de pacotes perdidos: timer individual por pacote; retransmite após timeout.
 * - [F3] Tratamento de pacotes fora de ordem: atrasa envio para simular chegada desordenada.
 * - [F4] Tratamento de pacotes duplicados: envia o mesmo segmento duas vezes.
 * - [F5] Tratamento de pacotes lentos: atraso > timeout força retransmissão.
 * - [F6] Buffer de pacotes enviados não reconhecidos (sendBuffer).
 * - [F7] Impressão de informações na console conforme especificação.
 * - [F8] Inicialização via teclado com default 127.0.0.1.
 */
public class Sender {

    // Constantes do protocolo

    /** até WINDOW_SIZE pacotes podem ficar sem ACK. */
    private static final int WINDOW_SIZE     = 4;

    /** se o ACK não chegar nesse tempo, retransmite apenas esse pacote. */
    private static final int TIMEOUT_MS      = 3000;

    /**
     * [F5] Atraso para envio lento — MAIOR que TIMEOUT_MS.
     * O timer dispara antes do pacote chegar, simulando link lento.
     */
    private static final int SLOW_DELAY_MS   = 5000;

    /**
     * [F3] Atraso para fora de ordem — MENOR que TIMEOUT_MS.
     * O pacote chega depois de outro com id maior, sem causar timeout.
     */
    private static final int OUT_ORDER_DELAY = 2500;

    /** Tamanho máximo do buffer UDP em bytes. */
    private static final int MAX_PACKET_SIZE = 65535;

    // Estado da janela deslizante

    /**
     * Próximo número de sequência a ser atribuído a uma nova mensagem.
     * Avança a cada novo pacote criado (não espera ACK).
     */
    private volatile int nextSeqNum = 0;

    /**
     * Base da janela: menor id ainda não reconhecido.
     * A janela cobre [sendBase, sendBase + WINDOW_SIZE - 1].
     * Avança quando pacotes na base da janela recebem ACK.
     */
    private volatile int sendBase = 0;

    // Buffers, timers e fila de input

    /**
     * [F6] Buffer de pacotes enviados aguardando ACK.
     * Chave: id do pacote. Valor: segmento original.
     * Usado para retransmissão em timeout e controle da janela.
     */
    private final Map<Integer, SegmentoConfiavel> sendBuffer = new ConcurrentHashMap<>();

    /**
     * Timers individuais por pacote — núcleo do SR.
     * [F2][F5] Cada pacote tem seu próprio timer; só ele é retransmitido ao expirar.
     * Chave: id. Valor: future agendado no scheduler.
     */
    private final Map<Integer, ScheduledFuture<?>> timers = new ConcurrentHashMap<>();

    /** Agendador de threads para os timers individuais de timeout. */
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(10);

    /**
     * Fila de pacotes prontos para envio, produzida pela InputThread e consumida pela SendLoopThread.
     * Desacopla leitura do teclado do controle de janela, permitindo paralelismo real:
     * enquanto um pacote lento ou com perda aguarda retransmissão, novos pacotes já
     * estão na fila e podem ser enviados assim que houver espaço na janela.
     */
    private final BlockingQueue<SegmentoConfiavel> filaEnvio = new LinkedBlockingQueue<>();

    // Rede

    private DatagramSocket socket;
    private InetAddress    receiverAddress;
    private int            receiverPort;

    // Ponto de entrada

    public static void main(String[] args) throws Exception {
        new Sender().iniciar();
    }

    public void iniciar() throws Exception {
        Scanner scanner = new Scanner(System.in);

        // [F8] Captura IP e porta com valor default 127.0.0.1
        System.out.print("Digite o IP do receiver [127.0.0.1]: ");
        String receiverIp = scanner.nextLine().trim();
        if (receiverIp.isEmpty()) receiverIp = "127.0.0.1";

        System.out.print("Digite a porta do receiver [9876]: ");
        String portaReceiverStr = scanner.nextLine().trim();
        receiverPort = portaReceiverStr.isEmpty() ? 9876 : Integer.parseInt(portaReceiverStr);

        System.out.print("Digite a porta local do sender [9875]: ");
        String portaSenderStr = scanner.nextLine().trim();
        int senderPort = portaSenderStr.isEmpty() ? 9875 : Integer.parseInt(portaSenderStr);

        receiverAddress = InetAddress.getByName(receiverIp);
        socket          = new DatagramSocket(senderPort);

        System.out.println("\nSender iniciado em 127.0.0.1:" + senderPort +
                           " | Receiver: " + receiverIp + ":" + receiverPort + "\n");

        // Inicia as threads
        new AckReceiverThread().start(); // Recebe ACKs em paralelo
        new SendLoopThread().start();    // Consome fila e envia respeitando a janela SR
        new InputThread(scanner).start(); // Lê do teclado e deposita na fila
    }

    // Métodos utilitários de rede e timers

    /** Serializa e envia um SegmentoConfiavel via UDP ao Receiver. */
    private void enviarSegmento(SegmentoConfiavel seg) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        ObjectOutputStream    oos = new ObjectOutputStream(bos);
        oos.writeObject(seg);
        byte[] data = bos.toByteArray();
        socket.send(new DatagramPacket(data, data.length, receiverAddress, receiverPort));
    }

    /**
     * [F2][F5] Inicia (ou reinicia) o timer individual de um pacote.
     * ao expirar, retransmite SOMENTE este pacote, não a janela inteira.
     */
    private void iniciarTimer(int id) {
        cancelarTimer(id);
        ScheduledFuture<?> future = scheduler.schedule(() -> {
            SegmentoConfiavel seg = sendBuffer.get(id);
            // [F7] Mensagem de timeout exata conforme especificação
            // Só imprime e retransmite se o pacote ainda estiver no buffer (ACK não chegou)
            if (seg != null) {
                System.out.println("\nMensagem id " + id + " deu timeout, reenviando.");
                try {
                    SegmentoConfiavel retransmissao =
                        new SegmentoConfiavel(id, seg.getMensagem(), false, "normal");
                    enviarSegmento(retransmissao);
                    iniciarTimer(id); // Reinicia o timer até o ACK chegar
                } catch (IOException e) {
                    e.printStackTrace();
                }
            }
        }, TIMEOUT_MS, TimeUnit.MILLISECONDS);
        timers.put(id, future);
    }

    /** Cancela o timer de um pacote (chamado ao receber o ACK correspondente). */
    private void cancelarTimer(int id) {
        ScheduledFuture<?> f = timers.remove(id);
        if (f != null) f.cancel(false);
    }

    // CLASSE ANINHADA 1: Thread de leitura do teclado

    /**
     * Lê mensagens e opções do usuário e deposita na filaEnvio.
     * Roda em paralelo às outras threads, permitindo que o usuário
     * envie novas mensagens mesmo enquanto há pacotes aguardando ACK.
     */
    private class InputThread extends Thread {

        private final Scanner scanner;

        InputThread(Scanner scanner) { this.scanner = scanner; }

        @Override
        public void run() {
            System.out.print("\nDigite a mensagem a ser enviada: ");
            while (true) {
                try {
                    // [F7] Captura a mensagem do teclado
                    String mensagem = scanner.nextLine().trim();
                    if (mensagem.isEmpty()) {
                        System.out.print("\nDigite a mensagem a ser enviada: ");
                        continue;
                    }

                    int id = nextSeqNum++;

                    // [F7] Exibe menu de opções de envio
                    System.out.println("Opcoes de envio:");
                    System.out.println("  1 - normal");
                    System.out.println("  2 - lento");
                    System.out.println("  3 - perda");
                    System.out.println("  4 - fora de ordem");
                    System.out.println("  5 - duplicada");
                    System.out.print("Escolha uma opcao: ");
                    String opcao = scanner.nextLine().trim();

                    String tipoEnvio;
                    switch (opcao) {
                        case "2": tipoEnvio = "lento";         break;
                        case "3": tipoEnvio = "perda";         break;
                        case "4": tipoEnvio = "fora de ordem"; break;
                        case "5": tipoEnvio = "duplicada";     break;
                        default:  tipoEnvio = "normal";        break;
                    }

                    SegmentoConfiavel seg = new SegmentoConfiavel(id, mensagem, false, tipoEnvio);

                    // [F7] Confirma envio na console
                    System.out.println("Mensagem \"" + mensagem + "\" enviada como " + tipoEnvio + " com id " + id);

                    // [F6] Registra no buffer antes de depositar na fila
                    sendBuffer.put(id, seg);

                    // Deposita na fila para a SendLoopThread processar
                    filaEnvio.put(seg);
                    System.out.print("\nDigite a mensagem a ser enviada: ");

                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    // CLASSE ANINHADA 2: Thread de envio com controle de janela

    /**
     * Consome pacotes da filaEnvio e os envia, respeitando a janela SR.
     *
     * Se a janela estiver cheia (id do pacote >= sendBase + WINDOW_SIZE),
     * recoloca o pacote na frente da fila e aguarda.
     *
     * Cada pacote é despachado em uma SendThread própria, então:
     * - Um pacote "lento" aguarda 5s na SendThread sem bloquear a SendLoopThread.
     * - Enquanto isso, outros pacotes dentro da janela são enviados imediatamente.
     * - Isso demonstra o paralelismo real do protocolo.
     */
    private class SendLoopThread extends Thread {

        @Override
        public void run() {
            while (true) {
                try {
                    // Pega o próximo pacote da fila (bloqueia se vazia)
                    SegmentoConfiavel seg = filaEnvio.take();

                    // [F6] Controle de janela: se a janela estiver cheia, aguarda
                    while (seg.getId() >= sendBase + WINDOW_SIZE) {
                        Thread.sleep(100);
                    }

                    // Despacha o envio em thread separada (não bloqueia o loop)
                    new SendThread(seg).start();

                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    // CLASSE ANINHADA 3: Thread de envio de um pacote específico

    /**
     * Executa o envio de um pacote conforme seu tipo de envio.
     * Corre em paralelo com outras SendThreads e com a AckReceiverThread.
     *
     * [F2] normal        — envio imediato + timer para detectar perda.
     * [F5] lento         — timer iniciado antes do envio (SLOW > TIMEOUT → força retransmissão).
     * [F2] perda         — pacote não é enviado; timer dispara e retransmite.
     * [F3] fora de ordem — timer iniciado; atraso < timeout simula chegada desordenada.
     * [F4] duplicada     — mesmo segmento enviado duas vezes.
     */
    private class SendThread extends Thread {

        private final SegmentoConfiavel segmento;

        SendThread(SegmentoConfiavel segmento) { this.segmento = segmento; }

        @Override
        public void run() {
            int    id   = segmento.getId();
            String tipo = segmento.getTipoEnvio();
            try {
                switch (tipo) {

                    case "normal":
                        // [F2] Envio imediato; timer detecta eventual perda do pacote ou do ACK
                        enviarSegmento(segmento);
                        iniciarTimer(id);
                        break;

                    case "lento":
                        // [F5] Timer iniciado ANTES do envio.
                        // SLOW_DELAY_MS (5s) > TIMEOUT_MS (3s) → timer dispara primeiro.
                        // Sender retransmite (timeout), e depois o original chega como duplicata.
                        iniciarTimer(id);
                        Thread.sleep(SLOW_DELAY_MS);
                        enviarSegmento(segmento); // envia sempre, mesmo após o ACK da retransmissão
                        break;

                    case "perda":
                        // [F2] Pacote não é enviado — simula perda total na rede.
                        // Timer disparará em TIMEOUT_MS e retransmitirá automaticamente.
                        iniciarTimer(id);
                        break;

                    case "fora de ordem":
                        // [F3] Atrasa este pacote; se outro com id maior for enviado logo em
                        // seguida, o Receiver receberá o maior primeiro → detecta fora de ordem.
                        // OUT_ORDER_DELAY (1.5s) < TIMEOUT_MS (3s) → não causa timeout.
                        iniciarTimer(id);
                        Thread.sleep(OUT_ORDER_DELAY);
                        enviarSegmento(segmento);
                        break;

                    case "duplicada":
                        // [F4] Envia o mesmo segmento duas vezes consecutivas.
                        // Receiver detecta a segunda cópia via conjunto receivedIds.
                        enviarSegmento(segmento);
                        enviarSegmento(segmento);
                        iniciarTimer(id);
                        break;
                }
            } catch (Exception e) {
                e.printStackTrace();
            }
        }
    }

    // CLASSE ANINHADA 4: Thread de recebimento de ACKs

    /**
     * Aguarda e processa ACKs enviados pelo Receiver.
     * Roda em paralelo ao envio — sem ela, o Sender não poderia avançar a janela.
     *
     * Ao receber um ACK:
     * 1. Cancela o timer individual do pacote reconhecido.
     * 2. Remove o pacote do sendBuffer.
     * 3. Avança sendBase enquanto o pacote na base tiver sido reconhecido.
     *    (SR: pacotes reconhecidos fora de ordem ficam marcados; a janela só avança
     *     quando a lacuna na base é preenchida.)
     */
    private class AckReceiverThread extends Thread {

        @Override
        public void run() {
            byte[] buf = new byte[MAX_PACKET_SIZE];
            while (true) {
                try {
                    DatagramPacket pkt = new DatagramPacket(buf, buf.length);
                    socket.receive(pkt);

                    ByteArrayInputStream bis = new ByteArrayInputStream(pkt.getData(), 0, pkt.getLength());
                    ObjectInputStream    ois = new ObjectInputStream(bis);
                    SegmentoConfiavel ack = (SegmentoConfiavel) ois.readObject();

                    if (!ack.isAck()) continue; // Ignora segmentos que não são ACK

                    int id = ack.getId();
                    if (!sendBuffer.containsKey(id)) continue; // ACK duplicado, já processado

                    // [F7] Mensagem de confirmação
                    System.out.println("\nMensagem id " + id + " recebida pelo receiver.");

                    // [F2] Cancela o timer do pacote reconhecido
                    cancelarTimer(id);

                    // [F6] Remove do buffer de envio
                    sendBuffer.remove(id);

                    // Avança sendBase até o próximo pacote pendente de ACK.
                    // a janela só desliza quando a lacuna na base é fechada.
                    while (!sendBuffer.containsKey(sendBase) && sendBase < nextSeqNum) {
                        sendBase++;
                    }

                } catch (Exception e) {
                    if (!socket.isClosed()) e.printStackTrace();
                }
            }
        }
    }
}
