import java.io.*;
import java.net.Socket;
import java.util.logging.Logger;

public class Client {

    private static final Logger logger = Logger.getLogger(Client.class.getName());

    public void start(String host, int controllerPort, int clientPort) throws IOException {
        String filename = "test.txt";
        String fileContent = "Hello from the client!";
        byte[] fileBytes = fileContent.getBytes();

        // Connect to Controller
        logger.info("Connecting to Controller on port " + controllerPort);
        Socket controllerSocket = new Socket(host, controllerPort);
        PrintWriter controllerOut = new PrintWriter(controllerSocket.getOutputStream(), true);
        BufferedReader controllerIn = new BufferedReader(new InputStreamReader(controllerSocket.getInputStream()));

        // Send STORE request
        logger.info("Sending STORE request");
        controllerOut.println("STORE " + filename + " " + fileBytes.length);

        // Read STORE_TO from Controller
        String response = controllerIn.readLine();
        logger.info("Received from Controller: " + response);
        int dstorePort = Integer.parseInt(response.split(" ")[1]);

        // Connect to Dstore
        logger.info("Connecting to Dstore on port " + dstorePort);
        Socket dstoreSocket = new Socket("localhost", dstorePort);
        PrintWriter dstoreOut = new PrintWriter(dstoreSocket.getOutputStream(), true);
        BufferedReader dstoreIn = new BufferedReader(new InputStreamReader(dstoreSocket.getInputStream()));
        OutputStream dstoreDataOut = dstoreSocket.getOutputStream();

        // Send STORE to Dstore
        dstoreOut.println("STORE " + filename + " " + fileBytes.length);

        // Wait for ACK
        String ack = dstoreIn.readLine();
        logger.info("Received from Dstore: " + ack);

        // Send file bytes
        dstoreDataOut.write(fileBytes);
        dstoreDataOut.flush();

        // Wait for STORE_COMPLETE from Controller
        String storeComplete = controllerIn.readLine();
        logger.info("Received from Controller: " + storeComplete);

        // Close all connections
        dstoreIn.close();
        dstoreOut.close();
        dstoreSocket.close();

        controllerIn.close();
        controllerOut.close();
        controllerSocket.close();
    }
}

