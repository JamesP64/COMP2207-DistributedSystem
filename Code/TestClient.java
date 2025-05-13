import java.io.*;
import java.net.*;
import java.util.*;

public class TestClient {
    private static final String FILENAME = "testfile.txt";
    private static final String FILE_CONTENT = "This is a test file.";
    private static final int FILE_SIZE = FILE_CONTENT.length();

    private final String controllerHost;
    private final int controllerPort;
    private final int timeout;

    public TestClient(String controllerHost, int controllerPort, int timeout) {
        this.controllerHost = controllerHost;
        this.controllerPort = controllerPort;
        this.timeout = timeout;
    }

    public void runTest() throws IOException, InterruptedException {
        System.out.println("Running STORE...");
        storeFile();

        //System.out.println("Simulating Dstore crash... (manually kill a Dstore now)");
        //Thread.sleep(5000); // Allow time for you to kill a Dstore manually

        System.out.println("Running LIST...");
        listFiles();

        System.out.println("Running LOAD...");
        loadFile();

        //System.out.println("Running REMOVE...");
        //removeFile();

        //System.out.println("Running LIST again...");
        //listFiles();
    }

    private void storeFile() throws IOException {
        Socket socket = new Socket(controllerHost, controllerPort);
        socket.setSoTimeout(timeout);

        PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
        BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));

        out.println("STORE " + FILENAME + " " + FILE_SIZE);
        String response = in.readLine();
        System.out.println("Controller: " + response);

        if (response.startsWith("STORE_TO")) {
            String[] parts = response.split(" ");
            for (int i = 1; i < parts.length; i++) {
                int dstorePort = Integer.parseInt(parts[i]);
                sendFileToDstore(dstorePort);
            }

            // Wait for STORE_COMPLETE
            String finalResponse = in.readLine();
            System.out.println("Final: " + finalResponse);
        }

        socket.close();
    }

    private void sendFileToDstore(int dstorePort) throws IOException {
        Socket dstoreSocket = new Socket("localhost", dstorePort);
        PrintWriter dstoreOut = new PrintWriter(dstoreSocket.getOutputStream(), true);
        BufferedOutputStream dstoreBin = new BufferedOutputStream(dstoreSocket.getOutputStream());

        dstoreOut.println("STORE " + FILENAME + " " + FILE_SIZE);
        dstoreBin.write(FILE_CONTENT.getBytes());
        dstoreBin.flush();
        dstoreSocket.close();
    }

    private void listFiles() throws IOException {
        try (Socket socket = new Socket(controllerHost, controllerPort)) {
            socket.setSoTimeout(timeout);
            PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));

            out.println("LIST");
            String response = in.readLine();
            System.out.println("LIST Response: " + response);
        }
    }

    private void loadFile() throws IOException {
        try (Socket socket = new Socket(controllerHost, controllerPort)) {
            socket.setSoTimeout(timeout);
            PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));

            out.println("LOAD " + FILENAME);
            String response = in.readLine();
            System.out.println("LOAD Response: " + response);

            if (response.startsWith("LOAD_FROM")) {
                String[] parts = response.split(" ");
                int dstorePort = Integer.parseInt(parts[1]);
                try (Socket dstoreSocket = new Socket("localhost", dstorePort)) {
                    PrintWriter dstoreOut = new PrintWriter(dstoreSocket.getOutputStream(), true);
                    InputStream dstoreIn = dstoreSocket.getInputStream();

                    dstoreOut.println("LOAD_DATA " + FILENAME);
                    byte[] data = dstoreIn.readNBytes(FILE_SIZE);
                    System.out.println("Received file content: " + new String(data));
                }
            }
        }
    }

    private void removeFile() throws IOException {
        try (Socket socket = new Socket(controllerHost, controllerPort)) {
            socket.setSoTimeout(timeout);
            PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));

            out.println("REMOVE " + FILENAME);
            String response = in.readLine();
            System.out.println("REMOVE Response: " + response);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            System.out.println("Usage: java TestClient <controller_host> <controller_port> <timeout_ms>");
            return;
        }
        String host = args[0];
        int port = Integer.parseInt(args[1]);
        int timeout = Integer.parseInt(args[2]);

        TestClient client = new TestClient(host, port, timeout);
        client.runTest();
    }
}
