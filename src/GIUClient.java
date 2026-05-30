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
public class GIUClient {

    // =========================================================================
    // MANDATORY TEAM CONFIGURATION PARAMETERS (UPDATE THESE)
    // =========================================================================
    private static final String SERVER_IP = "192.168.1.33"; // Target Host Remote Physical Address
    private static final int PORT = 3819;                 // Hardcoded derived port
    private static final String LEADER_ID = "19003819";   // Team Leader Student ID
    private static final int DIGIT_SUM = 28;              // Sum of last digits of all members

    // Protocol Constants
    private static final int BUFFER_SIZE = 1024;

    // Shared state variables for the asynchronous thread synchronization
    private static final Object ackLock = new Object();
    private static volatile int lastAckReceived = -1;
    private static volatile int nextSendSeqNum = 1;

    public static void main(String[] args) {
        System.out.println("=== GIU-NET UDP CLIENT INTERFACE ===");
        Scanner scanner = new Scanner(System.in);

        // Command Guard Restriction Check
        while (true) {
            System.out.print("Enter command to initialize socket pipeline: ");
            String initialCmd = scanner.nextLine().trim();
            if (initialCmd.equals("CONNECT")) {
                break;
            }
            System.out.println("Status: [AWAITING_HANDSHAKE] Binding to specific network interface...");
        }

        System.out.println("Opening client execution line... Routing toward: " + SERVER_IP + ":" + PORT);
        String serverIP = "192.168.1.33"; // <-- REPLACE THIS with the Server Laptop's actual IPv4 address from ipconfig
        InetSocketAddress bindAddress = new InetSocketAddress(serverIP, PORT);

        try (DatagramSocket clientSocket = new DatagramSocket()) {
            InetAddress serverAddress = InetAddress.getByName(SERVER_IP);
            byte[] rxBuffer = new byte[BUFFER_SIZE];

            // =================================================================
            // PHASE 1: MANDATORY HANDSHAKE TRANSMISSION
            // =================================================================
            String handshakeString = "HELLO-GIU-" + LEADER_ID + "-" + DIGIT_SUM;
            System.out.println("Status: [CONNECTING] dispatching authorization blueprint payload...");
            sendPacket(clientSocket, serverAddress, PORT, 0, handshakeString);

            // Catch Validation Returns
            DatagramPacket validationPacket = new DatagramPacket(rxBuffer, rxBuffer.length);
            clientSocket.setSoTimeout(4000); // Temporary safety timeout limit for handshake step

            try {
                clientSocket.receive(validationPacket);
            } catch (SocketTimeoutException e) {
                System.err.println("Network Error: Verification deadline lapsed. The target server did not respond.");
                return; // Exits main, try-with-resources closes socket
            }

            GIULogger.log("RECV", extractRawBytes(validationPacket), System.currentTimeMillis());

            int rxSeq = ((rxBuffer[0] & 0xFF) << 8) | (rxBuffer[1] & 0xFF);
            String responseStr = new String(rxBuffer, 2, validationPacket.getLength() - 2, "UTF-8").trim();

            String expectedResponse = "OK-GIU-" + LEADER_ID + "-" + DIGIT_SUM;

            if (rxSeq != 0 || !responseStr.equals(expectedResponse)) {
                System.err.println("Access Denied: Server handshake invalid or rejected: " + responseStr);
                return;
            }

            System.out.println("Status: [LINK_ESTABLISHED] Synchronization parameters matched perfectly.");
            clientSocket.setSoTimeout(0); // Remove lock for synchronous data looping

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
                            clientSocket.receive(inPacket);

                            GIULogger.log("RECV", extractRawBytes(inPacket), System.currentTimeMillis());

                            int seq = ((rxBuf[0] & 0xFF) << 8) | (rxBuf[1] & 0xFF);
                            String payload = new String(rxBuf, 2, inPacket.getLength() - 2, "UTF-8").trim();

                            if (payload.equals("EXIT")) {
                                System.out.println("\n[Connection closed by remote.]");
                                clientSocket.close(); // Explicitly adhere to Section 4.5.3 teardown rule
                                System.exit(0);
                            }

                            if (payload.startsWith("ACK: ")) {
                                try {
                                    int ackNum = Integer.parseInt(payload.substring(5).trim());
                                    synchronized (ackLock) {
                                        lastAckReceived = ackNum;
                                        ackLock.notifyAll(); // Unlock user entry loop thread
                                    }
                                } catch (NumberFormatException ignored) {}
                            } else {
                                // Standard inbound chat frame processing
                                System.out.println("\n[RECEIVED] " + payload);
                                System.out.print("> ");

                                // Immediate acknowledgment frame delivery
                                sendPacket(clientSocket, serverAddress, PORT, 0, "ACK: " + seq);
                            }
                        }
                    } catch (Exception e) {
                        // Suppress exception print if socket was closed intentionally by the main thread
                        if (!clientSocket.isClosed()) {
                            System.out.println("\nNetwork socket terminated.");
                        }
                    }
                }
            });
            receiverThread.start();

            // Main UI input thread management loop
            while (scanner.hasNextLine()) {
                String input = scanner.nextLine();
                if (input.trim().isEmpty()) {
                    System.out.print("> ");
                    continue;
                }

                if (input.equalsIgnoreCase("EXIT")) {
                    sendPacket(clientSocket, serverAddress, PORT, 0, "EXIT");
                    break; // Breaks loop, try-with-resources closes socket
                }

                // Process Stop-and-Wait Data Unit
                int currentSeq = nextSendSeqNum++;
                sendWithRetransmission(clientSocket, serverAddress, PORT, currentSeq, input);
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