import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;

public class RequestHandler implements Runnable {
    Controller controller;

    Socket incomingSocket;
    int outgoingPort;

    public RequestHandler (Controller controller, Socket incomingSocket) {
        this.controller = controller;
        this.incomingSocket = incomingSocket;
    }

    public void run() {
        try {
            handleRequestLoop();
        } catch (IOException | InterruptedException e) {
            e.printStackTrace();
        }
    }

    public void handleRequestLoop() throws IOException, InterruptedException {
        outgoingPort = incomingSocket.getPort();
        BufferedReader in = new BufferedReader(new InputStreamReader(incomingSocket.getInputStream()));
        PrintWriter out = new PrintWriter(incomingSocket.getOutputStream(), true);
        String msg;

        //Read message and call corresponding method
        while ((msg = in.readLine()) != null) {
            System.out.println("" + "Received: " + msg);

            //JOIN
            if (msg.startsWith(Protocol.JOIN_TOKEN)) {
                int dstorePort = Integer.parseInt(msg.split(" ")[1]);
                controller.join(dstorePort, incomingSocket);
            }
            //STORE
            else if (msg.startsWith(Protocol.STORE_TOKEN)) {
                String[] parts = msg.split(" ");
                String filename = parts[1];
                int filesize = Integer.parseInt(parts[2]);
                while (controller.getLock(filename)) {
                    System.out.println(filename + " is locked, waiting 0.1 seconds");
                    Thread.sleep(100);
                }
                controller.store(filename, filesize, out);
            }
            //LOAD
            else if (msg.startsWith(Protocol.LOAD_TOKEN)) {
                String filename = msg.split(" ")[1];
                while (controller.getLock(filename)) {
                    System.out.println(filename + " is locked, waiting 0.1 seconds");
                    Thread.sleep(100);
                }
                controller.load(filename, out, incomingSocket);
            }
            //RELOAD
            else if (msg.startsWith(Protocol.RELOAD_TOKEN)) {
                String filename = msg.split(" ")[1];
                while (controller.getLock(filename)) {
                    System.out.println(filename + " is locked, waiting 0.1 seconds");
                    Thread.sleep(100);
                }
                controller.reload(filename, out, incomingSocket);
            }
            //REMOVE
            else if (msg.startsWith(Protocol.REMOVE_TOKEN)) {
                String filename = msg.split(" ")[1];
                while (controller.getLock(filename)) {
                    System.out.println(filename + " is locked, waiting 0.1 seconds");
                    Thread.sleep(100);
                }
                controller.remove(filename, out);
            }
            //LIST
            else if (msg.startsWith(Protocol.LIST_TOKEN)) {
                controller.list(out, outgoingPort);
            }
            //Catch all for other messages
            else {
                System.err.println("Unknown message: " + msg);
            }
        }
        System.out.println("Connection closed with client on port " + outgoingPort);
        incomingSocket.close();
    }
}
