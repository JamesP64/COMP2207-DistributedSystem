import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;


public class Controller {

    //-----------------------------------------------------------------------------------------------------------------
    //Fields

    //Server socket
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
    private long rebalance_period;;

    //Map with Dstore ports and file counts
    private HashMap<Integer,Integer> dStores;

    //Maps to hold Dstore resources
    private HashMap<Integer, Socket> dStoreSockets = new HashMap<>();
    private HashMap<Integer, PrintWriter> dStoreWriters = new HashMap<>();
    private HashMap<Integer, BufferedReader> dStoreReaders = new HashMap<>();

    //Keeping track of ports that have been selected for a load operation
    private List<Integer> portsFromLastLoad;

    //Schedule for rebalances
    private ScheduledExecutorService rebalanceScheduler;

    //Schedule for heartbeat
    private ScheduledExecutorService heartbeatScheduler;

    //Logger
    private static final Logger logger = Logger.getLogger(Controller.class.getName());

    //-----------------------------------------------------------------------------------------------------------------
    //Main
    public static void main(String[] args) {
        try {
            int cport = Integer.parseInt(args[0]);
            int R = Integer.parseInt(args[1]);
            int timeout = Integer.parseInt(args[2]);
            long rebalance_period = Long.parseLong(args[3]);

            Controller controller = new Controller();
            controller.start(cport, R, timeout, rebalance_period);
        } catch (NumberFormatException e) {
            System.out.println("Invalid argument format. Ports and timeouts must be numbers.");
        } catch (IOException e) {
            System.out.println("Failed to start Controller: " + e.getMessage());
            e.printStackTrace();
        }
    }

    //-----------------------------------------------------------------------------------------------------------------
    //Start Method

    public void start (int _port, int _R, int _timeout, long _rebalance_period) throws IOException {
        //Sockets
        serverSocket = new ServerSocket(_port);

        //Fields
        index = new Index();
        this.R = _R;
        this.timeout = _timeout;
        this.rebalance_period = _rebalance_period;

        //Keeping track of Dstore's file load
        dStores = new HashMap<>();

        //Keeping track of ports for reloads
        portsFromLastLoad = new ArrayList<>();

        //Rebalance scheduling
        rebalanceScheduler = Executors.newScheduledThreadPool(1);
        rebalanceScheduler.scheduleAtFixedRate(new Runnable() {
            @Override
            public void run() {
                try {
                    rebalance();
                } catch (Exception e) {
                    logger.severe("Exception during rebalance: " + e.getMessage());
                }
            }
        }, rebalance_period, rebalance_period, TimeUnit.MILLISECONDS);

        //Heartbeat, to make sure Controller is still connected to DStores
        heartbeatScheduler = Executors.newScheduledThreadPool(1);
        heartbeatScheduler.scheduleAtFixedRate(new Runnable() {
            @Override
            public void run() {
                for (Map.Entry<Integer, Socket> entry : dStoreSockets.entrySet()) {
                    int port = entry.getKey();
                    Socket socket = entry.getValue();
                    PrintWriter out = dStoreWriters.get(port);
                    BufferedReader in = dStoreReaders.get(port);

                    try {
                        if (socket.isClosed()) {
                            logger.warning("Socket is closed for DStore " + port);
                            continue;
                        }

                        logger.info("Sending ping to Dstore");
                        out.println("ping");

                        socket.setSoTimeout((int) timeout);
                        String heartbeatMsg = in.readLine();

                        //Pong from Dstore
                        if ("pong".equals(heartbeatMsg)) {
                            logger.info("Received pong from " + port);
                        } else {
                            logger.warning("Did not receive valid pong from Dstore (was: " + heartbeatMsg + ")");
                            throw new IOException("Invalid pong from Dstore");
                        }
                    } catch (SocketTimeoutException e) {
                        logger.warning("Heartbeat timeout");

                        dStores.remove(port);
                        dStoreSockets.remove(port);
                        dStoreWriters.remove(port);
                        dStoreReaders.remove(port);
                        index.unregister(port);
                        logger.info("Removed unresponsive Dstore: " + port);
                    } catch (IOException e) {
                        logger.warning("IO error during heartbeat: " + e.getMessage());

                        dStores.remove(port);
                        dStoreSockets.remove(port);
                        dStoreWriters.remove(port);
                        dStoreReaders.remove(port);
                        index.unregister(port);
                        logger.info("Removed unresponsive Dstore: " + port);
                    }
                }
            }
        }, 10000, 10000, TimeUnit.MILLISECONDS);

        //First listen for joins only
        while (dStores.size() < R) {
            logger.info("Waiting for " + R + " DStores to join");
            Socket joinSocket = serverSocket.accept();
            BufferedReader joinIn = new BufferedReader(new InputStreamReader(joinSocket.getInputStream()));
            PrintWriter out = new PrintWriter(joinSocket.getOutputStream(), true);
            String msg = joinIn.readLine();

            if (msg.startsWith(Protocol.JOIN_TOKEN)) {
                logger.info("Received: " + Protocol.JOIN_TOKEN);
                dStoreOut = out;

                //Split the message
                String[] parts = msg.split(" ");
                int dstorePort = Integer.parseInt(parts[1]);

                //Dstore joins
                join(dstorePort, joinSocket);
            }else {
                logger.info("Ignoring message: " + msg + " waiting on ");
            }
        }

        //Listening for messages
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

                //Dstore joins
                join(dstorePort, incomingSocket);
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

                clientOut = out;

                //Split the message
                String[] parts = msg.split(" ");
                String filename = (parts[1]);

                //Reload
                reload(filename);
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

    //-----------------------------------------------------------------------------------------------------------------
    //Controller Operations

    //JOIN
    private void join(int _port, Socket socket) throws IOException {
        portsFromLastLoad.clear();

        dStores.put(_port, 0);
        dStoreSockets.put(_port, socket);
        dStoreWriters.put(_port, new PrintWriter(socket.getOutputStream(), true));
        dStoreReaders.put(_port, new BufferedReader(new InputStreamReader(socket.getInputStream())));
        logger.info("Added Dstore: " + _port);
    }

    //STORE
    private void store(String _filename, int _filesize) throws IOException {
        portsFromLastLoad.clear();

        //First checking if file already exists
        if (!index.addItem(_filename,_filesize)) {
            clientOut.println(Protocol.ERROR_FILE_ALREADY_EXISTS_TOKEN);
        }
        //Checking if enough DStores have joined
        else if (dStores.size() < R) {
            clientOut.println(Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN);
        }else {
            //Select DStores
            ArrayList<Integer> emptyestStores = getEmptyestDStores();
            String ports = listToStatement(emptyestStores);

            //Tell client what DStores to store to
            logger.info("Sending to client: " + Protocol.STORE_TO_TOKEN + ports);
            clientOut.println(Protocol.STORE_TO_TOKEN + ports);

            //For checking if all Dstores ACK
            int ackCount = 0;

            //Get all Dstore ACKs
            for (Integer dStorePort : emptyestStores) {
                //Wait for Dstore ACK
                logger.info("Waiting for ACK from " + dStorePort);
                BufferedReader dStoreACKIn = null;
                Socket dStoreACKSocket = null;
                try {
                    BufferedReader dStoreIn = dStoreReaders.get(dStorePort);
                    Socket dStoreSocket = dStoreSockets.get(dStorePort);
                    dStoreSocket.setSoTimeout((int) timeout);
                    String dStoreACKmsg = dStoreIn.readLine();

                    //ACK from Dstore
                    if (dStoreACKmsg.startsWith(Protocol.STORE_ACK_TOKEN)) {
                        logger.info("Received " + Protocol.STORE_ACK_TOKEN + " from " + dStorePort);

                        // Register Dstore to file
                        index.getItem(_filename).addDStore(dStorePort);

                        ackCount++;
                    }
                }
                //Could timout before ACK received
                catch (SocketTimeoutException e) {
                    logger.warning("Timeout waiting for ACK from Dstore");
                }
                //Close ACK handlers and reset timout no matter what
                finally {
                    if (dStoreACKIn != null) dStoreACKIn.close();
                    if (dStoreACKSocket != null) dStoreACKSocket.close();
                    serverSocket.setSoTimeout(0);
                }
            }

            if (ackCount < R) {
                logger.warning("Not enough ACKs received (" + ackCount + "/" + R + "). Aborting store.");
                index.removeItem(_filename);
                clientOut.println(Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN);
            } else {
                //Update index
                index.getItem(_filename).nextState();

                // Send store complete to client
                logger.info("Sending " + Protocol.STORE_COMPLETE_TOKEN + " to client");
                clientOut.println(Protocol.STORE_COMPLETE_TOKEN);
            }
        }
    }

    //LOAD
    private void load(String _filename) {
        //First check if enough DStores joined
        if (dStores.size() < R) {
            clientOut.println(Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN);
        }
        //Next check if index has the item
        else if (!index.hasItem(_filename)) {
            logger.info("File does not exist");
            clientOut.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN);
        }else {
            logger.info("Sending client Dstore and file size");

            //Get a port that has the item
            //Just picks first registered one
            //TODO: Make more efficient (?)
            int dStorePort = index.getItem(_filename).getDStores().get(0);
            portsFromLastLoad.add(dStorePort);

            clientOut.println(Protocol.LOAD_FROM_TOKEN + " " + dStorePort + " " + index.getFileSize(_filename));
        }
    }

    //RELOAD
    private void reload(String _filename) {
        //First check if enough DStores joined
        if (dStores.size() < R) {
            clientOut.println(Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN);
        }
        //Next check if index has the item
        else if (!index.hasItem(_filename)) {
            logger.info("File does not exist");
            clientOut.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN);
        }else {
            logger.info("Sending client Dstore and file size");

            //Get a port that has the item
            //Checks if it has been used before
            Boolean flag = true;
            int i = 0;
            while (flag == true) {
                int dStorePort = index.getItem(_filename).getDStores().get(i);
                //If cannot find any stores with the data
                if (i == index.getItem(_filename).getDStores().size()){
                    clientOut.println(Protocol.ERROR_LOAD_TOKEN);
                }
                //If found an unused port
                else if (!portsFromLastLoad.contains(dStorePort)){
                    //Break out of loop
                    flag = false;

                    portsFromLastLoad.add(dStorePort);

                    //Try this port
                    clientOut.println(Protocol.LOAD_FROM_TOKEN + " " + dStorePort + " " + index.getFileSize(_filename));
                }else {
                    i++;
                }
            }
        }
    }

    //REMOVE
    private void remove(String _filename) throws IOException {
        portsFromLastLoad.clear();

        if (!index.hasItem(_filename)) {
            clientOut.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN);
        }else {
            //Update index
            index.getItem(_filename).nextState();

            for (int port : index.getItem(_filename).getDStores()) {
                //Tell Dstore
                PrintWriter dStoreOut = dStoreWriters.get(port);
                dStoreOut.println(Protocol.REMOVE_TOKEN + " " + _filename);

                //Wait for Dstore ACK
                logger.info("Waiting for ACK from " + port);
                BufferedReader dStoreACKIn = null;
                Socket dStoreACKSocket = null;
                try {
                    serverSocket.setSoTimeout((int) timeout);
                    dStoreACKSocket = serverSocket.accept();

                    dStoreACKIn = new BufferedReader(new InputStreamReader(dStoreACKSocket.getInputStream()));
                    String dStoreACKmsg = dStoreACKIn.readLine();

                    //ACK from Dstore
                    if (dStoreACKmsg.startsWith(Protocol.REMOVE_ACK_TOKEN) || dStoreACKmsg.startsWith(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN)) {
                        logger.info("Received " + Protocol.STORE_ACK_TOKEN + " from Dstore");

                        index.getItem(_filename).removeDStore(port);
                    }
                }
                //Could timout before ACK received
                catch (SocketTimeoutException e) {
                    logger.warning("Timeout waiting for ACK from Dstore");
                }
                //Close ACK handlers and reset timout no matter what
                finally {
                    if (dStoreACKIn != null) dStoreACKIn.close();
                    if (dStoreACKSocket != null) dStoreACKSocket.close();
                    serverSocket.setSoTimeout(0);
                }
            }
            if (index.getItem(_filename).getDStores() == null) {
                //Update index
                index.getItem(_filename).nextState();
                //Remove item
                index.removeItem(_filename);
                // Send remove complete to client
                logger.info("Sending " + Protocol.REMOVE_COMPLETE_TOKEN + " to client");
                clientOut.println(Protocol.REMOVE_COMPLETE_TOKEN);
            }
        }
    }

    //LIST
    private void list() {
        portsFromLastLoad.clear();

        if (index.list() == null) {
            clientOut.println(Protocol.LIST_TOKEN);
        }else {
            clientOut.println(Protocol.LIST_TOKEN + " " + index.list());
        }
    }

    //REBALANCE
    private void rebalance() {
        portsFromLastLoad.clear();

        dStoreOut.println(Protocol.LIST_TOKEN);

    }

    //-----------------------------------------------------------------------------------------------------------------
    //Misc Methods

    //Select the R DStores with the least files stored
    private ArrayList<Integer> getEmptyestDStores() {
        ArrayList<Integer> leastStores = new ArrayList<>();
        HashMap<Integer, Integer> copy = new HashMap<>(dStores);

        for (int i = 0; i < R; i++) {
            int minFiles = Integer.MAX_VALUE;
            int minPort = -1;

            for (Map.Entry<Integer, Integer> entry : copy.entrySet()) {
                if (entry.getValue() < minFiles) {
                    minFiles = entry.getValue();
                    minPort = entry.getKey();
                }
            }

            if (minPort != -1) {
                leastStores.add(minPort);
                copy.remove(minPort);
            }
        }
        return leastStores;
    }

    //Turn a list of DStores to a statement for the client
    private String listToStatement(ArrayList<Integer> _ports) {
        StringBuilder statementBuilder = new StringBuilder();

        for (Integer port : _ports) {
            statementBuilder.append(" " + port);
        }

        return statementBuilder.toString();
    }

}
