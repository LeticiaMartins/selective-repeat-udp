import java.io.Serializable;

/**
 * Representa o segmento (pacote) transmitido entre Sender e Receiver.
 * Implementa Serializable para permitir serialização em bytes e transmissão via UDP.
 *
 * Utilizada OBRIGATORIAMENTE para todo envio e recebimento de informações
 * entre Sender e Receiver, conforme especificação do projeto.
 */
public class SegmentoConfiavel implements Serializable {

    private static final long serialVersionUID = 1L;

    // Número de sequência único do pacote.
    // Representa o pacote inteiro (e não um byte específico, como no TCP).
    private int id;

    // Conteúdo da mensagem a ser transmitida entre os processos.
    private String mensagem;

    // Flag que indica o tipo do segmento:
    // true  = este segmento é um ACK (reconhecimento), enviado pelo Receiver ao Sender.
    // false = este segmento carrega dados, enviado pelo Sender ao Receiver.
    private boolean ack;

    // Tipo de envio escolhido pelo usuário no Sender.
    // Valores possíveis: "normal", "lento", "perda", "fora de ordem", "duplicada".
    // Usado pelo Sender para simular diferentes condições de rede.
    private String tipoEnvio;

    /**
     * Construtor completo do segmento.
     *
     * @param id        Número de sequência do pacote.
     * @param mensagem  Conteúdo da mensagem (vazio em ACKs).
     * @param ack       true se for um ACK; false se for dado.
     * @param tipoEnvio Tipo de envio escolhido pelo usuário.
     */
    public SegmentoConfiavel(int id, String mensagem, boolean ack, String tipoEnvio) {
        this.id = id;
        this.mensagem = mensagem;
        this.ack = ack;
        this.tipoEnvio = tipoEnvio;
    }

    public int getId()          { return id; }
    public String getMensagem() { return mensagem; }
    public boolean isAck()      { return ack; }
    public String getTipoEnvio(){ return tipoEnvio; }

    @Override
    public String toString() {
        return "SegmentoConfiavel{id=" + id +
               ", mensagem='" + mensagem + '\'' +
               ", ack=" + ack +
               ", tipoEnvio='" + tipoEnvio + '\'' + '}';
    }
}
