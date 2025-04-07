import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.logging.Logger;


public class Controller {
    
    private ServerSocket serverSocket;
    //Universal In
    private BufferedReader in;

    //Writers for messages to client and dstore
    private PrintWriter clientOut;
    private PrintWriter dStoreOut;

    //Constructor fields
    private Index index;
    private int R;
    private long timeout;
    private long rebalance_factor;
    private int dStorePort;

    //Logger
    private static final Logger logger = Logger.getLogger(Controller.class.getName());

    public void start (int _port, int _R, long _timeout, long _rebalance_period) throws IOException {
        //Sockets
        serverSocket = new ServerSocket(_port);

        //Fields
        index = new Index();
        this.R = _R;
        this.timeout = _timeout;
        this.rebalance_factor = _rebalance_period;

        while (true) {
            logger.info("Opening socket to receive messages");
            Socket incomingSocket = serverSocket.accept();
            in = new BufferedReader(new InputStreamReader(incomingSocket.getInputStream()));
            PrintWriter out = new PrintWriter(incomingSocket.getOutputStream(), true);

            String msg = in.readLine();

            //JOIN
            if (msg.startsWith(Protocol.JOIN_TOKEN)) {
                logger.info("Received: " + Protocol.JOIN_TOKEN);
                dStoreOut = out;

                //Split the message
                String[] parts = msg.split(" ");
                int dstorePort = Integer.parseInt(parts[1]);

                //DStore joins
                join(dstorePort);
            }
            //STORE
            else if (msg.startsWith(Protocol.STORE_TOKEN)) {
                logger.info("Received: " + Protocol.STORE_TOKEN);
                clientOut = out;

                //Split the message
                String[] parts = msg.split(" ");
                String filename = (parts[1]);
                long filesize = Long.parseLong(parts[2]);

                //Store
                store(filename,filesize);

                incomingSocket.close();
            }
            else {
                logger.severe("Ignored message: " + msg);
                incomingSocket.close();
            }
        }
    }

    //JOIN
    public void join(int _port) {
        dStorePort = _port;
        logger.info("Added DStore: " + _port);
    }

    //STORE
    //TODO: Update with multiple stores
    public void store(String _filename, long _filesize) throws IOException {
        //Index updated with store_in_progress
        index.addItem(_filename,_filesize);
        index.getItem(_filename).addDStore(dStorePort);
        logger.info("Indexed item: " + _filename);

        //Tell client what DStores to store to
        logger.info("Sending to client: " + Protocol.STORE_TO_TOKEN + " " + dStorePort);
        clientOut.println(Protocol.STORE_TO_TOKEN + " " + dStorePort);

        //Wait for DStore ACK
        logger.info("Waiting for ACK from " + dStorePort);
        Socket dStoreACKSocket = serverSocket.accept();
        BufferedReader dStoreACKIn = new BufferedReader(new InputStreamReader(dStoreACKSocket.getInputStream()));
        String dStoreACKmsg = dStoreACKIn.readLine();

        //ACK from DStore
        if (dStoreACKmsg.startsWith(Protocol.STORE_ACK_TOKEN)) {
            logger.info("Received " + Protocol.STORE_ACK_TOKEN + " from DStore");

            //Update index
            index.getItem(_filename).nextState();

            // Send store complete to client
            logger.info("Sending " + Protocol.STORE_COMPLETE_TOKEN + " to client");
            clientOut.println(Protocol.STORE_COMPLETE_TOKEN);
        }

        dStoreACKSocket.close();
        dStoreACKIn.close();
    }



}
