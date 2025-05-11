import java.io.*;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;

public class TestClient {
    public static void main(String[] args) {
        final String CONTROLLER_HOST = "localhost";
        final int CONTROLLER_PORT = 12345;
        final String FILENAME = "testfile.txt";
        final int FILESIZE = 100; // in bytes
        final String FILE_CONTENT = "HelloWorld".repeat(10); // create 100 characters

        try {
            // ------------------- Connect to Controller -------------------
            System.out.println("Connecting to Controller at " + CONTROLLER_HOST + ":" + CONTROLLER_PORT + "...");
            Socket controllerSocket = new Socket(CONTROLLER_HOST, CONTROLLER_PORT);
            PrintWriter controllerOut = new PrintWriter(controllerSocket.getOutputStream(), true);
            BufferedReader controllerIn = new BufferedReader(new InputStreamReader(controllerSocket.getInputStream()));
            System.out.println("Connected to Controller!");

            // ------------------- First STORE Operation -------------------
            performStoreOperation(controllerOut, controllerIn, FILENAME, FILESIZE, FILE_CONTENT, CONTROLLER_HOST);

            // ------------------- Second STORE (Expect Error) -------------------
            System.out.println("\nSending duplicate STORE request...");
            controllerOut.println("STORE " + FILENAME + " " + FILESIZE);
            String errorResponse = controllerIn.readLine();
            System.out.println("Controller Response: " + errorResponse);
            if (!errorResponse.equals("ERROR_FILE_ALREADY_EXISTS")) {
                System.err.println("Did not receive expected ERROR_FILE_ALREADY_EXISTS");
            }

            // ------------------- LIST Operation -------------------
            System.out.println("\nSending LIST request...");
            controllerOut.println("LIST");
            String listResponse = controllerIn.readLine();
            System.out.println("Controller LIST Response: " + listResponse);
            if (!listResponse.contains(FILENAME)) {
                System.err.println("File not found in LIST response!");
            }

            // ------------------- LOAD Operation -------------------
            System.out.println("\nSending LOAD request...");
            controllerOut.println("LOAD " + FILENAME);
            String loadResponse = controllerIn.readLine();
            System.out.println("Controller LOAD Response: " + loadResponse);

            if (loadResponse.startsWith("LOAD_FROM")) {
                String[] parts = loadResponse.split(" ");
                int dstorePort = Integer.parseInt(parts[1]);
                int receivedFileSize = Integer.parseInt(parts[2]);

                System.out.println("Connecting to Dstore at port " + dstorePort + " to load file...");
                try (Socket dstoreSocket = new Socket(CONTROLLER_HOST, dstorePort);
                     PrintWriter dstoreOut = new PrintWriter(dstoreSocket.getOutputStream(), true);
                     InputStream dstoreIn = dstoreSocket.getInputStream()) {

                    // Send LOAD_DATA command
                    dstoreOut.println("LOAD_DATA " + FILENAME);

                    // Read file content
                    byte[] fileBytes = dstoreIn.readNBytes(receivedFileSize);
                    String receivedContent = new String(fileBytes, "UTF-8");

                    // Verify content
                    if (receivedContent.equals(FILE_CONTENT.substring(0, FILESIZE))) {
                        System.out.println("LOAD successful! File content matches.");
                    } else {
                        System.err.println("LOAD content mismatch!");
                    }
                }
            } else {
                System.err.println("LOAD failed: " + loadResponse);
            }

            // ------------------- REMOVE Operation -------------------
            System.out.println("\nSending REMOVE request...");
            controllerOut.println("REMOVE " + FILENAME);

            // Read REMOVE_ACK or error
            String removeResponse = controllerIn.readLine();
            System.out.println("Controller REMOVE Response: " + removeResponse);

            if ("REMOVE_COMPLETE".equals(removeResponse)) {
                System.out.println("File successfully removed!");
            } else {
                System.err.println("File removal failed or unexpected response: " + removeResponse);
            }


            // ------------------- Close Connection -------------------
            controllerOut.close();
            controllerIn.close();
            controllerSocket.close();
            System.out.println("\nClient finished!");

        } catch (IOException e) {
            System.err.println("Error: " + e.getMessage());
            e.printStackTrace();
        }
    }

    private static void performStoreOperation(PrintWriter controllerOut,
                                              BufferedReader controllerIn,
                                              String filename,
                                              int filesize,
                                              String content,
                                              String host) throws IOException {
        System.out.println("\n=== Performing Initial STORE ===");
        controllerOut.println("STORE " + filename + " " + filesize);

        // Get STORE_TO response
        String response = controllerIn.readLine();
        System.out.println("STORE_TO Response: " + response);

        if (!response.startsWith("STORE_TO")) {
            throw new IOException("Unexpected response: " + response);
        }

        // Connect to Dstores
        String[] parts = response.split(" ");
        List<Integer> dstorePorts = new ArrayList<>();
        for (int i = 1; i < parts.length; i++) {
            dstorePorts.add(Integer.parseInt(parts[i]));
        }

        // Send file to all Dstores
        for (int port : dstorePorts) {
            System.out.println("Storing to Dstore " + port);
            try (Socket dstoreSocket = new Socket(host, port);
                 PrintWriter dstoreOut = new PrintWriter(dstoreSocket.getOutputStream(), true);
                 BufferedReader dstoreIn = new BufferedReader(new InputStreamReader(dstoreSocket.getInputStream()))) {

                dstoreOut.println("STORE " + filename + " " + filesize);
                String ack = dstoreIn.readLine();
                if (!"ACK".equals(ack)) {
                    throw new IOException("Dstore " + port + " did not ACK");
                }
                dstoreOut.println(content.substring(0, filesize));
            }
        }

        // Wait for STORE_COMPLETE
        String finalResponse = controllerIn.readLine();
        System.out.println("STORE_COMPLETE Response: " + finalResponse);
        if (!"STORE_COMPLETE".equals(finalResponse)) {
            throw new IOException("Store failed: " + finalResponse);
        }
    }
}