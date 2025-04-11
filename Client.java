import java.io.*;
import java.net.Socket;

public class Client {

    private static final String HOST = "localhost";
    private static final int CONTROLLER_PORT = 12345;
    private static final String FILENAME = "testfile.txt";
    private static final String FILE_CONTENT = "This is a test file.\n";

    public static void main(String[] args) {
        try {
            // Step 1: Create the test file
            byte[] fileData = FILE_CONTENT.getBytes();

            // === STORE ===
            try (Socket controllerSocket = new Socket(HOST, CONTROLLER_PORT);
                 PrintWriter out = new PrintWriter(controllerSocket.getOutputStream(), true);
                 BufferedReader in = new BufferedReader(new InputStreamReader(controllerSocket.getInputStream()))) {

                System.out.println("Sending STORE request...");
                out.println("STORE " + FILENAME + " " + fileData.length);

                String response = in.readLine();
                if (response != null && response.startsWith("STORE_TO")) {
                    String[] parts = response.split(" ");
                    System.out.println("STORE_TO received: sending file to DStores...");
                    for (int i = 1; i < parts.length; i++) {
                        int dstorePort = Integer.parseInt(parts[i]);
                        try (Socket dstoreSocket = new Socket(HOST, dstorePort);
                             PrintWriter dstoreOut = new PrintWriter(dstoreSocket.getOutputStream(), true);
                             OutputStream dstoreDataOut = dstoreSocket.getOutputStream()) {

                            dstoreOut.println("STORE " + FILENAME + " " + fileData.length);
                            dstoreOut.flush(); // Force header to go first

// Wait briefly to ensure message is processed
                            Thread.sleep(100); // Add a small delay (optional but helps with timing)

                            dstoreDataOut.write(fileData);
                            dstoreDataOut.flush(); // Ensure file data is sent before closing

                        } catch (InterruptedException e) {
                            throw new RuntimeException(e);
                        }
                    }
                    // Wait for STORE_COMPLETE
                    response = in.readLine();
                    if ("STORE_COMPLETE".equals(response)) {
                        System.out.println("✅ STORE test passed.");
                    } else {
                        System.err.println("❌ STORE failed: " + response);
                        return;
                    }
                } else {
                    System.err.println("❌ STORE failed: No STORE_TO response.");
                    return;
                }
            }

            // === LOAD ===
            int loadPort = -1;
            int fileSize = -1;
            try (Socket controllerSocket = new Socket(HOST, CONTROLLER_PORT);
                 PrintWriter out = new PrintWriter(controllerSocket.getOutputStream(), true);
                 BufferedReader in = new BufferedReader(new InputStreamReader(controllerSocket.getInputStream()))) {

                System.out.println("Sending LOAD request...");
                out.println("LOAD " + FILENAME);

                String response = in.readLine();
                if (response != null && response.startsWith("LOAD_FROM")) {
                    String[] parts = response.split(" ");
                    loadPort = Integer.parseInt(parts[1]);
                    fileSize = Integer.parseInt(parts[2]);
                    System.out.println("LOAD_FROM received: connecting to DStore " + loadPort);
                } else {
                    System.err.println("❌ LOAD failed: " + response);
                    return;
                }
            }

            try (Socket dstoreSocket = new Socket(HOST, loadPort);
                 PrintWriter out = new PrintWriter(dstoreSocket.getOutputStream(), true);
                 InputStream in = dstoreSocket.getInputStream()) {

                out.println("LOAD_DATA " + FILENAME);
                byte[] buffer = new byte[fileSize];
                int bytesRead = in.read(buffer);

                String loadedContent = new String(buffer, 0, bytesRead);
                if (loadedContent.equals(FILE_CONTENT)) {
                    System.out.println("✅ LOAD test passed.");
                } else {
                    System.err.println("❌ LOAD failed: content mismatch.");
                    System.err.println("Expected: " + FILE_CONTENT);
                    System.err.println("Actual: " + loadedContent);
                    return;
                }
            }

            // === REMOVE ===
            try (Socket controllerSocket = new Socket(HOST, CONTROLLER_PORT);
                 PrintWriter out = new PrintWriter(controllerSocket.getOutputStream(), true);
                 BufferedReader in = new BufferedReader(new InputStreamReader(controllerSocket.getInputStream()))) {

                System.out.println("Sending REMOVE request...");
                out.println("REMOVE " + FILENAME);

                String response = in.readLine();
                if ("REMOVE_COMPLETE".equals(response)) {
                    System.out.println("✅ REMOVE test passed.");
                } else {
                    System.err.println("❌ REMOVE failed: " + response);
                }
            }

        } catch (IOException e) {
            e.printStackTrace();
        }
    }
}
