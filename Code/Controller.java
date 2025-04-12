import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.logging.*;
import java.util.logging.Formatter;


public class Controller {

    //-----------------------------------------------------------------------------------------------------------------
    //Fields

    //------------------Server socket
    private ServerSocket serverSocket;

    //------------------Dstore Communication
    //Map with Dstore ports and file counts
    private HashMap<Integer,Integer> dStores;

    //Maps to hold Dstore resources
    private HashMap<Integer, Socket> dStoreSockets = new HashMap<>();
    private HashMap<Integer, PrintWriter> dStoreWriters = new HashMap<>();
    private HashMap<Integer, BufferedReader> dStoreReaders = new HashMap<>();

    //TODO:REMOVE
    //private PrintWriter dStoreOut;

    //------------------Constructor fields
    private Index index;
    private int R;
    private long timeout;
    private long rebalance_period;

    //------------------Keeping track of ports that have been selected for a load operation
    private List<Integer> portsFromLastLoad;

    //------------------Queue requests during rebalance
    private volatile boolean isRebalancing = false;
    private Queue<Socket> requestQueue = new LinkedList<>();

    //------------------Lock off other processes during operations
    private volatile boolean processLock = false;

    //------------------Schedule for rebalances
    private ScheduledExecutorService rebalanceScheduler;

    //------------------Schedule for heartbeats
    private HeartbeatScheduler heartbeatScheduler;

    //------------------Logger
    static Logger logger = Logger.getLogger(Controller.class.getName());

    //------------------Rebalancer
    Rebalancer rebalancer;

    //------------------RequestHandler
    RequestHandler requestHandler;

    //-----------------------------------------------------------------------------------------------------------------
    //Main
    public static void main(String[] args) {
        //-------------------------Setup logger---------------------------
        logger.setUseParentHandlers(false);

        ConsoleHandler handler = new ConsoleHandler();
        handler.setFormatter(new Formatter() {
            @Override
            public String format(LogRecord record) {
                return record.getLevel() + ": " + record.getMessage() + "\n";
            }
        });
        logger.addHandler(handler);

        //-------------------------Start Controller---------------------------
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
        //-------------------------------------------------------------General Start Up

        //Reference to self for scoping
        Controller self = this;

        //Socket for incoming messages
        serverSocket = new ServerSocket(_port);

        //Fields
        index = new Index();
        this.R = _R;
        this.timeout = _timeout;
        this.rebalance_period = _rebalance_period;

        //Keeping track of each Dstore's file count
        dStores = new HashMap<>();

        //Keeping track of ports for reloads
        portsFromLastLoad = new ArrayList<>();

        //-------------------------------------------------------------Rebalance scheduling
        rebalanceScheduler = Executors.newScheduledThreadPool(1);
        rebalanceScheduler.scheduleAtFixedRate(new Runnable() {
            @Override
            public void run() {
                try {
                    // Wait if another process is running
                    int waitAttempts = 0;
                    while (processLock && waitAttempts < 10) {
                        logger.info("Rebalance waiting: processLock is active");
                        Thread.sleep(100);
                        waitAttempts++;
                    }

                    if (!processLock && dStores.size() >= R) {
                        processLock = true;
                        //Reset ports from last load command
                        portsFromLastLoad.clear();
                        //Ensure other things are blocked
                        isRebalancing = true;

                        //Call rebalancer
                        rebalancer = new Rebalancer(dStores, dStoreSockets, dStoreWriters, dStoreReaders, timeout, index, R);
                        rebalancer.rebalance();

                        //Open locks
                        isRebalancing = false;
                        processLock = false;

                        //Process queued requests
                        while (!requestQueue.isEmpty()) {
                            Socket socket = requestQueue.poll();
                            requestHandler = new RequestHandler(self, socket);
                            requestHandler.handleRequestLoop();
                        }
                    } else if (processLock) {
                        logger.warning("Rebalance skipped: processLock still active after waiting");
                    }
                } catch (Exception e) {
                    logger.severe("Exception during rebalance: " + e.getMessage());
                    processLock = false;
                }
            }
        }, rebalance_period, rebalance_period, TimeUnit.MILLISECONDS);

        //-------------------------------------------------------------Heartbeat, to make sure Controller is still connected to Dstores
        heartbeatScheduler = new HeartbeatScheduler(dStores,dStoreSockets,dStoreWriters,dStoreReaders,timeout,index);
        heartbeatScheduler.beat();

        //-------------------------------------------------------------First listen for joins only
        while (dStores.size() < R) {
            logger.info("Waiting for " + R + " Dstores to join");
            Socket joinSocket = serverSocket.accept();
            BufferedReader joinIn = new BufferedReader(new InputStreamReader(joinSocket.getInputStream()));
            PrintWriter out = new PrintWriter(joinSocket.getOutputStream(), true);
            String msg = joinIn.readLine();

            logger.info("Received " + msg);

            if (msg.startsWith(Protocol.JOIN_TOKEN)) {

                //Split the message
                String[] parts = msg.split(" ");
                int dstorePort = Integer.parseInt(parts[1]);

                //Dstore joins
                join(dstorePort, joinSocket);
            }else {
                logger.info("Ignoring message: " + msg + " waiting on ");
            }
        }

        //-------------------------------------------------------------Listening for messages after R DStores have joined
        while (true) {
            logger.info("Waiting for a new connection");
            Socket incomingSocket = serverSocket.accept();

            new Thread(() -> {
                try {
                    if (isRebalancing) {
                        logger.info("Rebalance in progress. Queuing request.");
                        synchronized (requestQueue) {
                            requestQueue.add(incomingSocket);
                        }
                        return;
                    }

                    //Handle Requests
                    requestHandler = new RequestHandler(this, incomingSocket);
                    requestHandler.handleRequestLoop();

                } catch (IOException e) {
                    logger.warning("Error in client handler thread: " + e.getMessage());
                }
            }).start();
        }
    }

    //-----------------------------------------------------------------------------------------------------------------
    //Controller Operations

    //JOIN
    void join(int _port, Socket socket) throws IOException {
        processLock = true;
        portsFromLastLoad.clear();

        dStores.put(_port, 0);
        dStoreSockets.put(_port, socket);
        dStoreWriters.put(_port, new PrintWriter(socket.getOutputStream(), true));
        dStoreReaders.put(_port, new BufferedReader(new InputStreamReader(socket.getInputStream())));
        logger.info("Added Dstore: " + _port);

        processLock = false;
    }

    //STORE
    void store(String _filename, int _filesize, PrintWriter out) throws IOException {
        processLock = true;
        portsFromLastLoad.clear();

        //First checking if file already exists
        if (!index.addItem(_filename,_filesize)) {
            out.println(Protocol.ERROR_FILE_ALREADY_EXISTS_TOKEN);
        }
        //Checking if enough Dstores have joined
        else if (dStores.size() < R) {
            out.println(Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN);
        }else {
            //Select Dstores
            ArrayList<Integer> emptyestStores = getEmptyestDStores();
            String ports = listToStatement(emptyestStores);

            //Tell client what Dstores to store to
            logger.info("Sending to client: " + Protocol.STORE_TO_TOKEN + ports);
            out.println(Protocol.STORE_TO_TOKEN + ports);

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
                out.println(Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN);
            } else {
                //Update index
                index.getItem(_filename).nextState();

                // Send store complete to client
                logger.info("Sending " + Protocol.STORE_COMPLETE_TOKEN + " to client");
                out.println(Protocol.STORE_COMPLETE_TOKEN);
            }
        }

        processLock = false;
    }

    //LOAD
    void load(String _filename, PrintWriter out) {
        processLock = true;

        //First check if enough Dstores joined
        if (dStores.size() < R) {
            out.println(Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN);
        }
        //Next check if index has the item
        else if (!index.hasItem(_filename)) {
            logger.info("File does not exist");
            out.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN);
        }else {
            logger.info("Sending client Dstore and file size");

            //Get a port that has the item
            //Just picks first registered one
            //TODO: Make more efficient (?)
            int dStorePort = index.getItem(_filename).getDStores().get(0);
            portsFromLastLoad.add(dStorePort);

            out.println(Protocol.LOAD_FROM_TOKEN + " " + dStorePort + " " + index.getFileSize(_filename));
        }

        processLock = false;
    }

    //RELOAD
    void reload(String _filename, PrintWriter out) {
        processLock = true;

        //First check if enough Dstores joined
        if (dStores.size() < R) {
            out.println(Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN);
        }
        //Next check if index has the item
        else if (!index.hasItem(_filename)) {
            logger.info("File does not exist");
            out.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN);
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
                    out.println(Protocol.ERROR_LOAD_TOKEN);
                }
                //If found an unused port
                else if (!portsFromLastLoad.contains(dStorePort)){
                    //Break out of loop
                    flag = false;

                    portsFromLastLoad.add(dStorePort);

                    //Try this port
                    out.println(Protocol.LOAD_FROM_TOKEN + " " + dStorePort + " " + index.getFileSize(_filename));
                }else {
                    i++;
                }
            }
        }

        processLock = false;
    }

    //REMOVE
    void remove(String _filename, PrintWriter out) throws IOException {
        processLock = true;
        portsFromLastLoad.clear();

        if (!index.hasItem(_filename)) {
            out.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN);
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
                out.println(Protocol.REMOVE_COMPLETE_TOKEN);
            }
        }

        processLock = false;
    }

    //LIST
    void list(PrintWriter _out, int _outgoingPort) {
        processLock = true;

        portsFromLastLoad.clear();

        if (index.getTotalFiles() == 0) {
            logger.info("Sending " + Protocol.LIST_TOKEN + " to " + _outgoingPort);
            _out.println(Protocol.LIST_TOKEN);
        }else {
            logger.info("Sending " + Protocol.LIST_TOKEN + " " + index.list() + " to " + _outgoingPort);
            _out.println(Protocol.LIST_TOKEN + " " + index.list());
        }

        processLock = false;
    }


    //-----------------------------------------------------------------------------------------------------------------
    //Misc Methods

    //Select the R Dstores with the least files stored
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

    //Turn a list of Dstores to a statement for the client
    private String listToStatement(ArrayList<Integer> _ports) {
        StringBuilder statementBuilder = new StringBuilder();

        for (Integer port : _ports) {
            statementBuilder.append(" " + port);
        }

        return statementBuilder.toString();
    }

    //Takes a space seperated list and creates a List object
    private List<String> processList (String _files) {
        List<String> list = new ArrayList<>();
        String[] parts = _files.split(" ");
        for (String part : parts) {
            list.add(part);
        }
        return list;
    }
}
