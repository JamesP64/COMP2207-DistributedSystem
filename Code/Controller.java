import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.*;
import java.util.logging.*;
import java.util.logging.Formatter;
import java.util.stream.Collectors;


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

    //------------------Constructor fields
    private Index index;
    private int R;
    private long timeout;
    private long rebalance_period;

    //------------------Keeping track of ports that have been selected for a load operation
    private List<Integer> portsFromLastLoad;

    //------------------ Keeping track of ongoing operations
    private Set<String> ongoingStores = Collections.synchronizedSet(new HashSet<>());
    private Set<String> ongoingRemoves = Collections.synchronizedSet(new HashSet<>());

    //------------------Queue requests during rebalance
    private volatile boolean isRebalancing = false;
    private Queue<Socket> requestQueue = new LinkedList<>();

    //------------------Lock off other processes during operations
    private volatile boolean processLock = false;

    //------------------Helper classes
    RebalanceScheduler rebalanceScheduler;
    HeartbeatScheduler heartbeatScheduler;
    Rebalancer rebalancer;
    RequestHandler requestHandler;

    //-----------------------------------------------------------------------------------------------------------------
    //Main
    public static void main(String[] args) {
        //-------------------------Start Controller---------------------------
        try {
            System.out.println("Starting controller");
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
        rebalanceScheduler = new RebalanceScheduler(this, rebalance_period);
        rebalanceScheduler.start();

        //-------------------------------------------------------------Heartbeat, to make sure Controller is still connected to Dstores
        heartbeatScheduler = new HeartbeatScheduler(this,dStores,dStoreSockets,dStoreWriters,dStoreReaders,timeout,index);
        heartbeatScheduler.beat();

        //-------------------------------------------------------------First listen for joins only
        while (dStores.size() < R) {
            System.out.println("Waiting for " + R + " Dstores to join");
            Socket joinSocket = serverSocket.accept();
            BufferedReader joinIn = new BufferedReader(new InputStreamReader(joinSocket.getInputStream()));
            PrintWriter out = new PrintWriter(joinSocket.getOutputStream(), true);
            String msg = joinIn.readLine();

            System.out.println("Received " + msg);

            if (msg.startsWith(Protocol.JOIN_TOKEN)) {

                //Split the message
                String[] parts = msg.split(" ");
                int dstorePort = Integer.parseInt(parts[1]);

                //Dstore joins
                join(dstorePort, joinSocket);
            }else {
                System.out.println("Ignoring message: " + msg + " waiting on ");
            }
        }

        //-------------------------------------------------------------Listening for messages after R DStores have joined
        while (true) {
            System.out.println("Waiting for a new connection");
            Socket incomingSocket = serverSocket.accept();

            new Thread(() -> {
                try {
                    if (isRebalancing) {
                        System.out.println("Rebalance in progress. Queuing request.");
                        synchronized (requestQueue) {
                            requestQueue.add(incomingSocket);
                        }
                        return;
                    }
                    //Handle Requests
                    requestHandler = new RequestHandler(this, incomingSocket);
                    requestHandler.handleRequestLoop();
                } catch (IOException e) {
                    System.out.println("Error in client handler thread: " + e.getMessage());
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
        System.out.println("Added Dstore: " + _port);

        rebalancer = new Rebalancer(dStores,dStoreSockets,dStoreWriters,dStoreReaders,timeout,index,R);
        safeRebalance();

        processLock = false;
    }

    //STORE
    void store(String _filename, int _filesize, PrintWriter out) throws IOException {
        processLock = true;
        portsFromLastLoad.clear();

        /*
        First checking if file already exists
        Synchronized to prevent race conditions*/
        synchronized (this) {
            if (!index.addItem(_filename, _filesize) || ongoingStores.contains(_filename) || ongoingRemoves.contains(_filename)) {
                out.println(Protocol.ERROR_FILE_ALREADY_EXISTS_TOKEN);
                processLock = false;
                return;
            }
            ongoingStores.add(_filename);
        }

        //Checking if enough Dstores have joined
        if (dStores.size() < R) {
            ongoingStores.remove(_filename);
            out.println(Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN);
        }else {
            //Select Dstores
            ArrayList<Integer> emptyestStores = getEmptyestDStores();
            String ports = listToStatement(emptyestStores);

            //Tell client what Dstores to store to
            System.out.println("Sending to client: " + Protocol.STORE_TO_TOKEN + ports);
            out.println(Protocol.STORE_TO_TOKEN + ports);

            //For checking if all Dstores ACK
            int ackCount = 0;

            //Get all Dstore ACKs
            for (Integer dStorePort : emptyestStores) {
                //Wait for Dstore ACK
                System.out.println("Waiting for ACK from " + dStorePort);
                BufferedReader dStoreACKIn = null;
                Socket dStoreACKSocket = null;
                try {
                    BufferedReader dStoreIn = dStoreReaders.get(dStorePort);
                    Socket dStoreSocket = dStoreSockets.get(dStorePort);
                    dStoreSocket.setSoTimeout((int) timeout);
                    String dStoreACKmsg = dStoreIn.readLine();

                    //ACK from Dstore
                    if (dStoreACKmsg.startsWith(Protocol.STORE_ACK_TOKEN)) {
                        System.out.println("" +
                                "Received " + Protocol.STORE_ACK_TOKEN + " from " + dStorePort);

                        // Register Dstore to file
                        index.getItem(_filename).addDStore(dStorePort);

                        ackCount++;
                    }
                }
                //Could timout before ACK received
                catch (SocketTimeoutException e) {
                    System.err.println("Timeout waiting for ACK from Dstore");
                }
                //Close ACK handlers and reset timout no matter what
                finally {
                    if (dStoreACKIn != null) dStoreACKIn.close();
                    if (dStoreACKSocket != null) dStoreACKSocket.close();
                    serverSocket.setSoTimeout(0);
                }
            }

            if (ackCount < R) {
                System.err.println("Not enough ACKs received (" + ackCount + "/" + R + "). Aborting store.");
                index.removeItem(_filename);
                ongoingStores.remove(_filename);
                out.println(Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN);
            } else {
                //Update index
                index.getItem(_filename).nextState();
                ongoingStores.remove(_filename);

                // Send store complete to client
                System.out.println("Sending " + Protocol.STORE_COMPLETE_TOKEN + " to client");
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
        else if (ongoingStores.contains(_filename) || ongoingRemoves.contains(_filename) || !index.hasItem(_filename)) {
            System.err.println("File does not exist");
            out.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN);
        }else {
            System.out.println("Sending client Dstore and file size");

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
            System.err.println("File does not exist");
            out.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN);
        }else {
            System.out.println("Sending client Dstore and file size");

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

        synchronized (this) {
            if (!index.hasItem(_filename) || (ongoingRemoves.contains(_filename))) {
                out.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN);
                processLock = false;
                return;
            }
            ongoingRemoves.add(_filename);
        }

        //Update index
        index.getItem(_filename).nextState();

        for (int port : index.getItem(_filename).getDStores()) {
            //Tell Dstore
            PrintWriter dStoreOut = dStoreWriters.get(port);
            dStoreOut.println(Protocol.REMOVE_TOKEN + " " + _filename);

            //Wait for Dstore ACK
            System.out.println("Waiting for ACK from " + port);
            BufferedReader dStoreACKIn = null;
            Socket dStoreACKSocket = null;
            try {
                serverSocket.setSoTimeout((int) timeout);
                dStoreACKSocket = serverSocket.accept();

                dStoreACKIn = new BufferedReader(new InputStreamReader(dStoreACKSocket.getInputStream()));
                String dStoreACKmsg = dStoreACKIn.readLine();

                //ACK from Dstore
                if (dStoreACKmsg.startsWith(Protocol.REMOVE_ACK_TOKEN) || dStoreACKmsg.startsWith(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN)) {
                    System.out.println("Received " + Protocol.STORE_ACK_TOKEN + " from Dstore");

                    index.getItem(_filename).removeDStore(port);
                }
            }
            //Could timout before ACK received
            catch (SocketTimeoutException e) {
                System.err.println("Timeout waiting for ACK from Dstore");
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
            System.out.println("Sending " + Protocol.REMOVE_COMPLETE_TOKEN + " to client");
            out.println(Protocol.REMOVE_COMPLETE_TOKEN);
        }
        ongoingRemoves.remove(_filename);
        processLock = false;
    }

    //LIST
    void list(PrintWriter _out, int _outgoingPort) {
        processLock = true;
        portsFromLastLoad.clear();

        // Filter out files being stored or removed
        List<String> availableFiles = index.listAsObject().stream()
                .filter(f -> !ongoingStores.contains(f) && !ongoingRemoves.contains(f))
                .collect(Collectors.toList());

        if (availableFiles.isEmpty()) {
            System.out.println("Sending " + Protocol.LIST_TOKEN + " to " + _outgoingPort);
            _out.println(Protocol.LIST_TOKEN);
        }else {
            System.out.println("Sending " + Protocol.LIST_TOKEN + " " + index.list() + " to " + _outgoingPort);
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

    public boolean isProcessLocked() { return processLock; }
    public void setProcessLock(Boolean processLock) {
        this.processLock = processLock;
    }

    public boolean hasEnoughDstores() { return dStores.size() >= R; }
    public void clearPortsFromLastLoad() { portsFromLastLoad.clear(); }

    public void setRebalancing(boolean value) { isRebalancing = value; }
    public boolean isRebalancing() { return isRebalancing; }

    public Queue<Socket> getRequestQueue() { return requestQueue; }
    public Rebalancer createRebalancer() {
        return new Rebalancer(dStores, dStoreSockets, dStoreWriters, dStoreReaders, timeout, index, R);
    }

    public void safeRebalance() {
        new Thread(() -> {
            System.out.println("Waiting for ongoing operations to finish before rebalancing");
            while (!ongoingStores.isEmpty() || !ongoingRemoves.isEmpty()) {
                try {
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    e.printStackTrace();
                }
            }

            System.out.println("No ongoing operations to handle,  starting rebalance");
            setRebalancing(true);

            rebalancer = createRebalancer();
            rebalancer.rebalance();

            setRebalancing(false);

            synchronized (requestQueue) {
                while (!requestQueue.isEmpty()) {
                    Socket socket = requestQueue.poll();
                    new Thread(() -> {
                        try {
                            requestHandler = new RequestHandler(this, socket);
                            requestHandler.handleRequestLoop();
                        } catch (IOException e) {
                            System.err.println("Error handling queued request: " + e.getMessage());
                        }
                    }).start();
                }
            }
        }).start();
    }

    public void updateStores(HashMap<Integer,Integer> dStores,
                             HashMap<Integer, Socket> dStoreSockets,
                             HashMap<Integer, PrintWriter> dStoreWriters,
                             HashMap<Integer, BufferedReader> dStoreReaders) {
        this.dStores = dStores;
        this.dStoreSockets = dStoreSockets;
        this.dStoreWriters = dStoreWriters;
        this.dStoreReaders = dStoreReaders;
    }


}
