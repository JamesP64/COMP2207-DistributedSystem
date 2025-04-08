import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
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
    private int timeout;
    private long rebalance_factor;
    private int dStorePort;

    //Logger
    private static final Logger logger = Logger.getLogger(Controller.class.getName());

    public void start (int _port, int _R, int _timeout, long _rebalance_period) throws IOException {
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
                int filesize = Integer.parseInt(parts[2]);

                //Store
                store(filename,filesize);

                incomingSocket.close();
            }
            //LOAD
            else if (msg.startsWith(Protocol.LOAD_TOKEN)) {
                logger.info("Received: " + Protocol.STORE_TOKEN);
                clientOut = out;

                //Split the message
                String[] parts = msg.split(" ");
                String filename = (parts[1]);

                //Load
                load(filename);
            }
            //RELOAD
            else if (msg.startsWith(Protocol.RELOAD_TOKEN)) {
                logger.info("Received: " + Protocol.RELOAD_TOKEN);
                //TODO: reload stuff
            }
            //REMOVE
            else if (msg.startsWith(Protocol.REMOVE_TOKEN)) {
                logger.info("Received: " + Protocol.REMOVE_TOKEN);
                clientOut = out;

                //Split the message
                String[] parts = msg.split(" ");
                String filename = (parts[1]);

                remove(filename);
            }
            //LIST
            else if (msg.startsWith(Protocol.LIST_TOKEN)) {
                list();
            } else {
                logger.severe("Ignored message: " + msg);
                incomingSocket.close();
            }
        }
    }

    //JOIN
    private void join(int _port) {
        dStorePort = _port;
        logger.info("Added DStore: " + _port);
    }

    //STORE
    //TODO: Update with multiple stores
    private void store(String _filename, int _filesize) throws IOException {
        //First checking if file exists
        if (!index.addItem(_filename,_filesize)) {
            clientOut.println(Protocol.ERROR_FILE_ALREADY_EXISTS_TOKEN);
        }else {
            //File added to index
            index.getItem(_filename).addDStore(dStorePort);
            logger.info("Indexed item: " + _filename);

            //Tell client what DStores to store to
            logger.info("Sending to client: " + Protocol.STORE_TO_TOKEN + " " + dStorePort);
            clientOut.println(Protocol.STORE_TO_TOKEN + " " + dStorePort);

            //Wait for DStore ACK
            logger.info("Waiting for ACK from " + dStorePort);
            BufferedReader dStoreACKIn = null;
            Socket dStoreACKSocket = null;
            try {
                serverSocket.setSoTimeout(timeout);
                dStoreACKSocket = serverSocket.accept();

                dStoreACKIn = new BufferedReader(new InputStreamReader(dStoreACKSocket.getInputStream()));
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
            }
            //Could timout before ACK received
            catch (SocketTimeoutException e) {
                logger.warning("Timeout waiting for ACK from DStore");
                index.removeItem(_filename);
            }
            //Close ACK handlers and reset timout no matter what
            finally {
                if (dStoreACKIn != null) dStoreACKIn.close();
                if (dStoreACKSocket != null) dStoreACKSocket.close();
                serverSocket.setSoTimeout(0);
            }
        }
    }

    //LOAD
    private void load(String _filename) {
        if (index.hasItem(_filename)) {
            logger.info("Sending client DStore and file size");
            clientOut.println(Protocol.LOAD_FROM_TOKEN + " " + dStorePort + " " + index.getFileSize(_filename));
        }else {
            logger.info("File does not exist");
            clientOut.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN);
        }
    }

    //REMOVE
    private void remove(String _filename) throws IOException {
        if (!index.hasItem(_filename)) {
            clientOut.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN);
        }else {
            //Update index
            index.getItem(_filename).nextState();

            //TODO: For each

            //Tell Dstore
            dStoreOut.println(Protocol.REMOVE_TOKEN + " " + _filename);

            //Wait for DStore ACK
            logger.info("Waiting for ACK from " + dStorePort);
            BufferedReader dStoreACKIn = null;
            Socket dStoreACKSocket = null;
            try {
                serverSocket.setSoTimeout(timeout);
                dStoreACKSocket = serverSocket.accept();

                dStoreACKIn = new BufferedReader(new InputStreamReader(dStoreACKSocket.getInputStream()));
                String dStoreACKmsg = dStoreACKIn.readLine();

                //ACK from DStore
                if (dStoreACKmsg.startsWith(Protocol.REMOVE_ACK_TOKEN)) {
                    logger.info("Received " + Protocol.STORE_ACK_TOKEN + " from DStore");

                    //Update index
                    index.getItem(_filename).nextState();

                    //Remove item
                    index.removeItem(_filename);

                    // Send remove complete to client
                    logger.info("Sending " + Protocol.REMOVE_COMPLETE_TOKEN + " to client");
                    clientOut.println(Protocol.REMOVE_COMPLETE_TOKEN);
                }
            }
            //Could timout before ACK received
            catch (SocketTimeoutException e) {
                logger.warning("Timeout waiting for ACK from DStore");
            }
            //Close ACK handlers and reset timout no matter what
            finally {
                if (dStoreACKIn != null) dStoreACKIn.close();
                if (dStoreACKSocket != null) dStoreACKSocket.close();
                serverSocket.setSoTimeout(0);
            }
        }
    }

    //LIST
    private void list() {
        if (index.list() == null) {
            clientOut.println(Protocol.LIST_TOKEN);
        }else {
            clientOut.println(Protocol.LIST_TOKEN + " " + index.list());
        }
    }


}
