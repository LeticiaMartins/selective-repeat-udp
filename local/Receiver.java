import java.io.*;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Receiver: implementa o lado receptor do protocolo de Repetição Seletiva sobre UDP.
 *
 * Funcionalidades implementadas (referenciadas pelos comentários [Fx]):
 * - [F3] Tratamento de pacotes fora de ordem: buffering e entrega sequencial.
 * - [F4] Tratamento de pacotes duplicados: detecção via conjunto de ids já recebidos.
 * - [F6] Buffer de pacotes recebidos fora de ordem (receiveBuffer).
 * - [F7] Impressão de informações na console conforme especificação.
 * - [F8] Inicialização via teclado com default 127.0.0.1.
 */
public class Receiver {

    private static final int MAX_PACKET_SIZE = 65535;

    // Estado do receptor

    /**
     * Próximo número de sequência esperado para entrega em ordem.
     * O Receiver aguarda o pacote com este id para entregar à camada de aplicação.
     */
    private int expectedSeqNum = 0;

    /**
     * [F6] Buffer de pacotes recebidos fora de ordem, aguardando entrega sequencial.
     * Chave: id do pacote. Valor: segmento recebido.
     * SR: o Receiver faz buffering de pacotes fora de ordem (diferente do Go-Back-N,
     * que os descartaria).
     */
    private final Map<Integer, SegmentoConfiavel> receiveBuffer = new ConcurrentHashMap<>();

    /**
     * [F4] Conjunto de ids de pacotes já recebidos, usado para detectar duplicatas.
     * Um pacote é duplicata se seu id já constar neste conjunto.
     */
    private final Set<Integer> receivedIds = ConcurrentHashMap.newKeySet();

    // Rede

    private DatagramSocket  socket;

    /** Endereço IP do Sender (descoberto no primeiro pacote recebido). */
    private volatile InetAddress senderAddress;

    /** Porta do Sender (descoberta no primeiro pacote recebido). */
    private volatile int         senderPort;

    // Ponto de entrada

    public static void main(String[] args) throws Exception {
        new Receiver().iniciar();
    }

    public void iniciar() throws Exception {
        Scanner scanner = new Scanner(System.in);

        // [F8] Captura IP e porta com valor default 127.0.0.1
        System.out.print("Digite o IP do receiver [127.0.0.1]: ");
        String receiverIp = scanner.nextLine().trim();
        if (receiverIp.isEmpty()) receiverIp = "127.0.0.1";

        System.out.print("Digite a porta do receiver [9876]: ");
        String portaStr = scanner.nextLine().trim();
        int receiverPort = portaStr.isEmpty() ? 9876 : Integer.parseInt(portaStr);

        socket = new DatagramSocket(receiverPort, InetAddress.getByName(receiverIp));
        System.out.println("\nReceiver aguardando mensagens em " + receiverIp + ":" + receiverPort + "...\n");

        // Inicia a thread de recebimento
        new ReceiveThread().start();

        // Mantém o processo ativo
        while (true) Thread.sleep(1000);
    }

    // Métodos utilitários

    /**
     * Envia um ACK ao Sender confirmando o recebimento do pacote com o id informado.
     * o Receiver envia ACK para CADA pacote recebido (inclusive os fora de ordem).
     */
    private void enviarAck(int id) throws IOException {
        SegmentoConfiavel ack = new SegmentoConfiavel(id, "", true, "normal");
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        ObjectOutputStream oos    = new ObjectOutputStream(bos);
        oos.writeObject(ack);
        byte[] data = bos.toByteArray();
        socket.send(new DatagramPacket(data, data.length, senderAddress, senderPort));
    }

    /**
     * [F3] Entrega pacotes do receiveBuffer em ordem sequencial para a camada de aplicação.
     * Chamado após receber um pacote que preenche uma lacuna na sequência.
     * O ACK desses pacotes já foi enviado quando foram recebidos (fora de ordem).
     */
    private void entregarDoBuffer() throws IOException {
        while (receiveBuffer.containsKey(expectedSeqNum)) {
            receiveBuffer.remove(expectedSeqNum);
            // [F7] Pacote anteriormente fora de ordem agora pode ser entregue em ordem
            System.out.println("Mensagem id " + expectedSeqNum +
                " recebida na ordem, entregando para a camada de aplicacao.");
            expectedSeqNum++;
        }
    }

    // Thread de recebimento de pacotes

    /**
     * Thread principal do Receiver: recebe pacotes UDP continuamente e os classifica em:
     * - Duplicata : id já recebido anteriormente → descarta, reenvia ACK.
     * - Na ordem   : id == expectedSeqNum → entrega imediata à aplicação.
     * - Fora de ordem: id > expectedSeqNum → faz buffering (SR), envia ACK.
     */
    private class ReceiveThread extends Thread {

        @Override
        public void run() {
            byte[] buf = new byte[MAX_PACKET_SIZE];
            while (true) {
                try {
                    DatagramPacket packetRecebido = new DatagramPacket(buf, buf.length);
                    socket.receive(packetRecebido);

                    // Captura endereço e porta do Sender para responder com ACK
                    senderAddress = packetRecebido.getAddress();
                    senderPort    = packetRecebido.getPort();

                    // Desserializa o segmento recebido
                    ByteArrayInputStream bis = new ByteArrayInputStream(
                        packetRecebido.getData(), 0, packetRecebido.getLength());
                    ObjectInputStream ois    = new ObjectInputStream(bis);
                    SegmentoConfiavel seg    = (SegmentoConfiavel) ois.readObject();

                    int id = seg.getId();

                    // -----------------------------------------------------------
                    // [F4] Detecção de pacotes duplicados
                    // Um pacote é duplicata se:
                    //   (a) seu id já está no conjunto receivedIds, OU
                    //   (b) seu id é menor que expectedSeqNum (já entregue à aplicação).
                    // -----------------------------------------------------------
                    if (receivedIds.contains(id) || id < expectedSeqNum) {
                        // [F7] Exibe aviso de duplicata
                        System.out.println("Mensagem id " + id + " recebida de forma duplicada");
                        // Reenvia ACK (o ACK original pode ter sido perdido)
                        enviarAck(id);
                        continue;
                    }

                    // Registra o id como recebido para detecção futura de duplicatas
                    receivedIds.add(id);

                    if (id == expectedSeqNum) {
                        // Pacote recebido na ordem esperada → entrega imediata
                        // [F7] Exibe entrega em ordem
                        System.out.println("Mensagem id " + id +
                            " recebida na ordem, entregando para a camada de aplicacao.");
                        enviarAck(id);
                        expectedSeqNum++;

                        // [F3] Verifica se há pacotes no buffer prontos para entrega sequencial
                        entregarDoBuffer();

                    } else {
                        // [F3] Pacote recebido FORA DE ORDEM (id > expectedSeqNum)
                        receiveBuffer.put(id, seg);

                        // Monta a lista de identificadores que ainda não chegaram (lacunas)
                        List<Integer> naoRecebidos = new ArrayList<>();
                        for (int i = expectedSeqNum; i < id; i++) {
                            if (!receivedIds.contains(i)) {
                                naoRecebidos.add(i);
                            }
                        }

                        // [F7] Exibe aviso de fora de ordem com os ids faltantes
                        System.out.println("Mensagem id " + id +
                            " recebida fora de ordem, ainda nao recebidos os identificadores " +
                            naoRecebidos);

                        // envia ACK mesmo para pacotes fora de ordem
                        // informa ao Sender que este pacote foi recebido com sucesso
                        enviarAck(id);
                    }

                } catch (Exception e) {
                    if (!socket.isClosed()) e.printStackTrace();
                }
            }
        }
    }
}
