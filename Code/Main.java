import java.io.IOException;

public class Main {

    public static void main(String[] args) {
        // Define the ports and paths (customize these as needed)
        int controllerPort = 8080;
        int dStorePort = 8081;
        int clientPort = 8082;
        String fileFolder = "./dstore_files";

        long timeout = 5000; // Example timeout
        long rebalanceFactor = 10000; // Example rebalance factor
        int R = 3; // Example value for replication

        // Create and start the Controller
        Controller controller = new Controller();
        new Thread(() -> {
            try {
                controller.start(controllerPort, R, timeout, rebalanceFactor);
            } catch (IOException e) {
                System.err.println("Error starting controller: " + e.getMessage());
            }
        }).start();

        // Create and start the DStore
        DStore dStore = new DStore();
        new Thread(() -> {
            try {
                dStore.start(dStorePort, controllerPort, timeout, fileFolder);
            } catch (IOException e) {
                System.err.println("Error starting DStore: " + e.getMessage());
            }
        }).start();

        // Create and start the Client
        Client client = new Client();
        new Thread(() -> {
            try {
                client.start("localhost", controllerPort, clientPort);
            } catch (IOException e) {
                System.err.println("Error starting client: " + e.getMessage());
            }
        }).start();
    }
}
