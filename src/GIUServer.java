import java.io.*;
import java.net.*;
import java.util.Scanner;

/**
 * CNET101: Computer Networks - Spring 2026 Project
 * GIU-Net: UDP Chat Application
 * * PORT DERIVATION FORMULA:
 * Take the last 4 digits of the Leader's ID. If below 1024, add 1000.
 * Example: Leader ID 20012345 -> Last 4 digits = 2345 (>= 1024) -> Port = 2345
 */
public class GIUServer {

    // =========================================================================
    // MANDATORY TEAM CONFIGURATION PARAMETERS (UPDATE THESE)
    // =========================================================================
    private static final int PORT = 3819;               // Hardcoded derived port
    private static final String LEADER_ID = "19003819"; // Team Leader Student ID
    private static final int DIGIT_SUM = 28;            // Sum of last digits of all members

    // Protocol Constants
    private static final int BUFFER_SIZE = 1024;

    // Shared state variables for the asynchronous thread synchronization
    private static final Object ackLock = new Object();
    private static volatile int lastAckReceived = -1;
    private static volatile int nextSendSeqNum = 1;

    public static void main(String[] args) {
        System.out.println("=== GIU-NET UDP SERVER HOST ===");
        System.out.println("Hardcoded Target Port: " + PORT);

        try (DatagramSocket serverSocket = new DatagramSocket(PORT)) {
            byte[] receiveBuffer = new byte[BUFFER_SIZE];

            // =================================================================
            // PHASE 1: MANDATORY HANDSHAKE VERIFICATION
            // =================================================================
            System.out.println("Status: [AWAITING_HANDSHAKE] Listening on port " + PORT + "...");
            DatagramPacket handshakePacket = new DatagramPacket(receiveBuffer, receiveBuffer.length);
            serverSocket.receive(handshakePacket);

            // Log raw packet data right after execution
            GIULogger.log("RECV", extractRawBytes(handshakePacket), System.currentTimeMillis());

            // Parse Custom 2-Byte Seq + Payload Layout
            int rxSeq = ((receiveBuffer[0] & 0xFF) << 8) | (receiveBuffer[1] & 0xFF);
            String handshakePayload = new String(receiveBuffer, 2, handshakePacket.getLength() - 2, "UTF-8").trim();

            InetAddress clientAddress = handshakePacket.getAddress();
            int clientPort = handshakePacket.getPort();

            String expectedHandshake = "HELLO-GIU-" + LEADER_ID + "-" + DIGIT_SUM;

            if (rxSeq != 0 || !handshakePayload.equals(expectedHandshake)) {
                System.err.println("Security Alert: Threat/Mismatch Detected. Dropping frame.");
                sendPacket(serverSocket, clientAddress, clientPort, 0, "REJECTED");
                return; // Exits main, try-with-resources closes the socket cleanly
            }

            // Connection Authenticated -> Reply with confirmation token
            System.out.println("Status: [AUTHENTICATED] Custom identification structure matched.");
            sendPacket(serverSocket, clientAddress, clientPort, 0, "OK-GIU-" + LEADER_ID + "-" + DIGIT_SUM);

            // =================================================================
            // PHASE 2: BI-DIRECTIONAL ASYNCHRONOUS CHAT ENGINE
            // =================================================================
            System.out.println("\nSession Status: [ACTIVE] Type messages below. Type 'EXIT' to disconnect.");
            System.out.print("> ");

            // Background daemon listener thread for incoming streams
            Thread receiverThread = new Thread(new Runnable() {
                @Override
                public void run() {
                    try {
                        while (!Thread.currentThread().isInterrupted()) {
                            byte[] rxBuf = new byte[BUFFER_SIZE];
                            DatagramPacket inPacket = new DatagramPacket(rxBuf, rxBuf.length);
                            serverSocket.receive(inPacket);

                            GIULogger.log("RECV", extractRawBytes(inPacket), System.currentTimeMillis());

                            int seq = ((rxBuf[0] & 0xFF) << 8) | (rxBuf[1] & 0xFF);
                            String payload = new String(rxBuf, 2, inPacket.getLength() - 2, "UTF-8").trim();

                            if (payload.equals("EXIT")) {
                                System.out.println("\n[Connection closed by remote.]");
                                serverSocket.close(); // Explicitly adhere to Section 4.5.3 teardown rule
                                System.exit(0);
                            }

                            if (payload.startsWith("ACK: ")) {
                                try {
                                    int ackNum = Integer.parseInt(payload.substring(5).trim());
                                    synchronized (ackLock) {
                                        lastAckReceived = ackNum;
                                        ackLock.notifyAll(); // Wake up user submission thread
                                    }
                                } catch (NumberFormatException ignored) {}
                            } else {
                                // Standard inbound chat frame processing
                                System.out.println("\n[RECEIVED] " + payload);
                                System.out.print("> ");

                                // Immediate acknowledgment frame delivery
                                sendPacket(serverSocket, clientAddress, clientPort, 0, "ACK: " + seq);
                            }
                        }
                    } catch (Exception e) {
                        // Suppress exception print if socket was closed intentionally by the main thread
                        if (!serverSocket.isClosed()) {
                            System.out.println("\nNetwork socket terminated.");
                        }
                    }
                }
            });
            receiverThread.start();

            // Main UI input thread management loop
            Scanner scanner = new Scanner(System.in);
            while (scanner.hasNextLine()) {
                String input = scanner.nextLine();
                if (input.trim().isEmpty()) {
                    System.out.print("> ");
                    continue;
                }

                if (input.equalsIgnoreCase("EXIT")) {
                    sendPacket(serverSocket, clientAddress, clientPort, 0, "EXIT");
                    break; // Breaks loop, try-with-resources closes socket
                }

                // Process Stop-and-Wait Data Unit
                int currentSeq = nextSendSeqNum++;
                sendWithRetransmission(serverSocket, clientAddress, clientPort, currentSeq, input);
                System.out.print("> ");
            }

        } catch (IOException e) {
            System.err.println("Fatal System Interrupt: " + e.getMessage());
        }
    }

    // Encapsulates standard payload with 2-byte big-endian sequence number
    private static void sendPacket(DatagramSocket socket, InetAddress addr, int port, int seq, String payload) throws IOException {
        byte[] payloadBytes = payload.getBytes("UTF-8");
        byte[] packetBytes = new byte[2 + payloadBytes.length];

        packetBytes[0] = (byte) ((seq >> 8) & 0xFF);
        packetBytes[1] = (byte) (seq & 0xFF);
        System.arraycopy(payloadBytes, 0, packetBytes, 2, payloadBytes.length);

        DatagramPacket packet = new DatagramPacket(packetBytes, packetBytes.length, addr, port);
        socket.send(packet);
        GIULogger.log("SEND", packetBytes, System.currentTimeMillis());
    }

    // Implements Section 4.5.2 Stop-and-Wait Retransmission Timer
    private static void sendWithRetransmission(DatagramSocket socket, InetAddress addr, int port, int seq, String msg) throws IOException {
        int attempts = 0;
        boolean acked = false;

        while (attempts < 2 && !acked) {
            sendPacket(socket, addr, port, seq, msg);
            attempts++;

            synchronized (ackLock) {
                long startTime = System.currentTimeMillis();
                while (lastAckReceived != seq) {
                    long timeLeft = 3000 - (System.currentTimeMillis() - startTime);
                    if (timeLeft <= 0) break;
                    try {
                        ackLock.wait(timeLeft);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
                if (lastAckReceived == seq) {
                    acked = true;
                }
            }

            if (!acked && attempts == 1) {
                System.out.println("[TIMEOUT] Retrying...");
            }
        }

        if (!acked) {
            System.out.println("[CONNECTION LOST]");
            socket.close();
            System.exit(0);
        }
    }

    private static byte[] extractRawBytes(DatagramPacket p) {
        byte[] out = new byte[p.getLength()];
        System.arraycopy(p.getData(), p.getOffset(), out, 0, p.getLength());
        return out;
    }
}