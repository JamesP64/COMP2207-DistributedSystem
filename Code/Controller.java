import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;


public class Controller {

    //-----------------------------------------------------------------------------------------------------------------
    //Fields

    //--------------------------Server socket
    private ServerSocket serverSocket;


    //--------------------------Dstore Communication
    //Map with Dstore ports and file counts
    private HashMap<Integer,Integer> dStores;

    //Maps to hold Dstore resources
    private HashMap<Integer, Socket> dStoreSockets = new HashMap<>();
    private HashMap<Integer, PrintWriter> dStoreWriters = new HashMap<>();
    private HashMap<Integer, BufferedReader> dStoreReaders = new HashMap<>();
    private Map<Integer, BlockingQueue<String>> dstoreMsgQueues = new ConcurrentHashMap<>();

    Map<Integer, Pair<List<String>, List<String>>> plannedRebalances;



    //--------------------------Constructor fields
    private Index index;
    private int R;
    private long timeout;
    private long rebalance_period;


    //--------------------------Keeping track of ports that have been selected for a load operation for each client
    private HashMap<Socket, List<Integer>> portsFromLastLoad;


    //--------------------------Thread safety
    //Keeping track of ongoing operations
    private Set<String> ongoingStores = Collections.synchronizedSet(new HashSet<>());
    private Set<String> ongoingRemoves = Collections.synchronizedSet(new HashSet<>());

    //Queue requests during rebalance
    private volatile boolean isRebalancing = false;
    private Queue<Socket> requestQueue = new LinkedList<>();

    //Lock off other processes during operations (Per file)
    private volatile ConcurrentHashMap<String,Boolean> processLocks = new ConcurrentHashMap<>();


    //--------------------------Helper classes
    private static ScheduledExecutorService scheduler;

//    HeartbeatScheduler heartbeatScheduler;
    //RequestHandler requestHandler;

    //-----------------------------------------------------------------------------------------------------------------
    //Main
    public static void main(String[] args) {
        try {
            System.out.println("Starting controller");
            int cport = Integer.parseInt(args[0]);
            int R = Integer.parseInt(args[1]);
            int timeout = Integer.parseInt(args[2]);
            long rebalance_period = Long.parseLong(args[3]);
            scheduler = Executors.newScheduledThreadPool(1);

            Controller controller = new Controller();
            controller.start(cport, R, timeout, rebalance_period);
        } catch (NumberFormatException e) {
            System.err.println("Invalid format. Ports and timeouts must be numbers.");
        } catch (IOException e) {
            System.err.println("Couldn't start the controller: " + e.getMessage());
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
        portsFromLastLoad = new HashMap<>();

        //-------------------------------------------------------------Rebalance scheduling
        scheduler.scheduleAtFixedRate(() -> {
            try {
                if (!this.isRebalancing() && this.hasEnoughDstores()) {
                    this.safeRebalance();
                }
            } catch (Exception e) {
                System.err.println("Exception during rebalance: " + e.getMessage());
            }
        }, rebalance_period, rebalance_period, TimeUnit.MILLISECONDS);

        //-------------------------------------------------------------Heartbeat, to make sure Controller is still connected to Dstores
//        heartbeatScheduler = new HeartbeatScheduler(this,dStores,dStoreSockets,dStoreWriters,dStoreReaders,timeout,index);
//        heartbeatScheduler.beat();

        //-------------------------------------------------------------First listen for joins only
        while (!haveEnoughDstoresJoined()) {
            System.out.println("Waiting for " + R + " Dstores to join");
            Socket joinSocket = serverSocket.accept();
            BufferedReader joinIn = new BufferedReader(new InputStreamReader(joinSocket.getInputStream()));
            String msg = joinIn.readLine();

            System.out.println("Received " + msg);

            if (msg == null) {
                System.err.println("Client disconnected before sending full request.");
                return;
            }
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
                    //requestHandler = new RequestHandler(this, incomingSocket);
                    handleRequestLoop(incomingSocket);
                } catch (IOException e) {
                    System.out.println("Error in client handler thread: " + e.getMessage());
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }).start();
        }
    }

    //-----------------------------------------------------------------------------------------------------------------
    //Controller Operations

    //JOIN
    void join(int _port, Socket socket) throws IOException {
        if (dStores.containsKey(_port)) {
            System.err.println("Dstore " + _port + " already joined. Ignoring re-JOIN.");
            socket.close();
            return;
        }

        portsFromLastLoad.clear();

        //Save the dStore resources
        dStores.put(_port, 0);
        dStoreSockets.put(_port, socket);
        dStoreWriters.put(_port, new PrintWriter(socket.getOutputStream(), true));
        dStoreReaders.put(_port, new BufferedReader(new InputStreamReader(socket.getInputStream())));
        System.out.println("Added Dstore: " + _port);

        BlockingQueue<String> msgQueue = new LinkedBlockingQueue<>();
        dstoreMsgQueues.put(_port, msgQueue);

        new Thread(() -> {
            try {
                BufferedReader reader = dStoreReaders.get(_port);
                while (true) {
                    try {
                        String line = reader.readLine();
                        if (line == null) {
                            break;
                        }
                        msgQueue.put(line);
                    } catch (SocketTimeoutException e) {
                        continue;
                    }
                }
            } catch (IOException | InterruptedException e) {
                System.err.println("DstoreListener for " + _port + " terminated: " + e.getMessage());
            }
        }).start();

        //Rebalance unless <R DStores joined
        if (haveEnoughDstoresJoined()) {
            System.out.println("New dstore joined, rebalancing");
            safeRebalance();
        }
    }

    //STORE
    void store(String _filename, int _filesize, PrintWriter out) throws IOException {
        processLocks.put(_filename,true);
        portsFromLastLoad.clear();

        /* First checking if file already exists
        Synchronized to prevent race conditions */
        synchronized (this) {
            if (index.hasItem(_filename) || ongoingStores.contains(_filename) || ongoingRemoves.contains(_filename)) {
                out.println(Protocol.ERROR_FILE_ALREADY_EXISTS_TOKEN);
                processLocks.put(_filename,false);
                return;
            }else {
                System.out.println("Adding " + _filename + " to index");
                if (index.addItem(_filename,_filesize)) {
                    System.out.println("Successfully added file");
                }else {
                    System.out.println("Could not add file to index");
                }

            }
            ongoingStores.add(_filename);
        }

        //Checking if enough Dstores have joined
        if (!haveEnoughDstoresJoined()) {
            ongoingStores.remove(_filename);
            out.println(Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN);
            System.out.println("Not enough Dstores have joined!");
        }else {
            //Select Dstores
            ArrayList<Integer> emptyestStores = getEmptyestDStores();
            String ports = listToStatement(emptyestStores);

            System.out.println("Storing to: " + ports);

            //Tell client what Dstores to store to
            System.out.println("Sending to client: " + Protocol.STORE_TO_TOKEN + ports);
            out.println(Protocol.STORE_TO_TOKEN + ports);

            //For checking if all Dstores ACK
            int ackCount = 0;

            //Get all Dstore ACKs
            for (Integer dStorePort : emptyestStores) {
                //Wait for Dstore ACK
                System.out.println("Waiting for ACK from " + dStorePort);
                try {
                    BufferedReader dStoreIn = dStoreReaders.get(dStorePort);
                    Socket dStoreSocket = dStoreSockets.get(dStorePort);
                    String dStoreACKmsg = dstoreMsgQueues.get(dStorePort).poll(timeout, TimeUnit.MILLISECONDS);;

                    //ACK from Dstore
                    if (dStoreACKmsg == null) {
                        System.out.println("Null message from dstore");
                        index.removeItem(_filename);
                        ongoingStores.remove(_filename);
                        out.println(Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN);
                        return;
                    }
                    if (dStoreACKmsg.startsWith(Protocol.STORE_ACK_TOKEN)) {
                        System.out.println("Received " + Protocol.STORE_ACK_TOKEN + " from " + dStorePort);

                        // Register Dstore to file
                        index.getItem(_filename).addDStore(dStorePort);

                        ackCount++;
                    }
                }
                //Could time out before ACK received
                catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                //Close ACK handlers and reset timout no matter what
                finally {
                    //serverSocket.setSoTimeout(0);
                    processLocks.put(_filename,false);
                }
            }

            //If there was not enough acks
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
        System.out.println(processLocks.keys());
        System.out.println(processLocks.values());
        processLocks.put(_filename,false);
    }

    //LOAD
    void load(String _filename, PrintWriter out, Socket incomingSocket) {
        System.out.println("Handling LOAD for file: " + _filename);
        processLocks.put(_filename,true);

        //First check if enough Dstores joined
        if (!haveEnoughDstoresJoined()) {
            out.println(Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN);
        }
        if (!haveEnoughDstoresJoined()) {
            out.println(Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN);
        }
        //Next check if index has the item
        else if (!index.hasItem(_filename)) {
            System.err.println("File does not exist");
            out.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN);
            processLocks.put(_filename,false);
            out.flush();
            return;
        }else {
            System.out.println("Sending client Dstore and file size");

            /* Get a port that has the item
            Just picks first registered one */
            if (index.getItem(_filename).getDStores().size() == 0) {
                System.out.println("File is stored by no dstores");
            }else {
                int dStorePort = index.getItem(_filename).getDStores().get(0);

                //Establish Socket in this map if not done already
                if(portsFromLastLoad.containsKey(incomingSocket)) {
                    portsFromLastLoad.get(incomingSocket).add(dStorePort);
                }else {
                    List<Integer> newList = new ArrayList<>();
                    newList.add(dStorePort);
                    portsFromLastLoad.put(incomingSocket, newList);
                }

                out.println(Protocol.LOAD_FROM_TOKEN + " " + dStorePort + " " + index.getFileSize(_filename));
            }

        }
        processLocks.put(_filename,false);
    }

    //RELOAD
    void reload(String _filename, PrintWriter out, Socket incomingSocket) {
        processLocks.put(_filename,true);

        //First check if enough Dstores joined
        if (!haveEnoughDstoresJoined()) {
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
            List<Integer> portsContainingFile = index.getItem(_filename).getDStores();
            Boolean flag = false;
            for (Integer port : portsContainingFile) {
                if (!portsFromLastLoad.getOrDefault(incomingSocket, new ArrayList<>()).contains(port)) {
                    portsFromLastLoad.computeIfAbsent(incomingSocket, k -> new ArrayList<>()).add(port);
                    out.println(Protocol.LOAD_FROM_TOKEN + " " + port + " " + index.getFileSize(_filename));
                    flag = true;
                    break;
                }
            }

            if (!flag) {
                System.err.println("No available Dstores for reload");
                out.println(Protocol.ERROR_LOAD_TOKEN);
                portsFromLastLoad.remove(incomingSocket);
            }
        }
        processLocks.put(_filename,false);
    }

    //REMOVE
    void remove(String _filename, PrintWriter out) throws IOException {
        System.out.println("Handling REMOVE for file: " + _filename);
        processLocks.put(_filename,true);
        portsFromLastLoad.clear();

        synchronized (this) {
            if (!index.hasItem(_filename) || (ongoingRemoves.contains(_filename))) {
                out.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN);
                out.flush();
                processLocks.put(_filename,false);
                return;
            }
            ongoingRemoves.add(_filename);
        }

        index.getItem(_filename).nextState();

        List<Integer> dstorePorts = new ArrayList<>(index.getItem(_filename).getDStores());

        for (int port : dstorePorts) {
            //Tell Dstore
            PrintWriter dStoreOut = dStoreWriters.get(port);
            dStoreOut.println(Protocol.REMOVE_TOKEN + " " + _filename);

            //Wait for Dstore ACK
            System.out.println("Waiting for ACK from " + port);
            try {
                //serverSocket.setSoTimeout((int) timeout);

                BufferedReader dStoreACKIn = dStoreReaders.get(port);
                String dStoreACKmsg = dstoreMsgQueues.get(port).poll(timeout, TimeUnit.MILLISECONDS);

                if (dStoreACKmsg == null) {
                    System.out.println("Null message from dstore");
                    out.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN);
                    processLocks.put(_filename,false);
                    return;
                }

                //ACK from Dstore
                if (dStoreACKmsg.startsWith(Protocol.REMOVE_ACK_TOKEN) || dStoreACKmsg.startsWith(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN)) {
                    System.out.println("Received " + Protocol.REMOVE_ACK_TOKEN + " from Dstore");

                    index.getItem(_filename).removeDStore(port);
                }
            }
            //Could timout before ACK received
            catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
            //Close ACK handlers and reset timout no matter what
            finally {
                // serverSocket.setSoTimeout(0);
            }
        }
        if (index.getItem(_filename).getDStores().isEmpty()) {
            //Update index
            index.getItem(_filename).nextState();
            //Remove item
            index.removeItem(_filename);
            // Send remove complete to client
            System.out.println("Sending " + Protocol.REMOVE_COMPLETE_TOKEN + " to client");
            out.println(Protocol.REMOVE_COMPLETE_TOKEN);
        }
        ongoingRemoves.remove(_filename);
        processLocks.put(_filename,false);
    }

    //LIST
    void list(PrintWriter _out, int _outgoingPort) {
        portsFromLastLoad.clear();

        // Filter out files being stored or removed
        List<String> availableFiles = index.listAsObject().stream()
                .filter(f -> !ongoingStores.contains(f) && !ongoingRemoves.contains(f))
                .collect(Collectors.toList());

        if (availableFiles.isEmpty()) {
            System.out.println("Controller Sending " + Protocol.LIST_TOKEN + " to " + _outgoingPort);
            _out.println(Protocol.LIST_TOKEN);
        }else {
            System.out.println("Sending " + Protocol.LIST_TOKEN + " " + index.list() + " to " + _outgoingPort);
            _out.println(Protocol.LIST_TOKEN + " " + index.list());
        }
    }

    public void rebalance() {
        //----------------------------------Plan the Actions needed to rebalance stores----------------------------------
        HashMap<Integer, List<String>> dstoreLists = new HashMap<>();

//        for (Map.Entry<Integer, Integer> entry : dStores.entrySet()) {
//            System.out.println(entry.getKey() + entry.getValue());
//        }
//        for (Map.Entry<Integer, BufferedReader> entry : dStoreReaders.entrySet()) {
//            System.out.println(entry.getKey());
//        }
//        for (Map.Entry<Integer, Socket> entry : dStoreSockets.entrySet()) {
//            System.out.println(entry.getKey());
//        }

        for (Map.Entry<Integer, Integer> entry : dStores.entrySet()) {
            int port = entry.getKey();
            PrintWriter dStoreOut = dStoreWriters.get(port);
            Socket socket = dStoreSockets.get(port);
            BlockingQueue<String> msgQueue = dstoreMsgQueues.get(port);

            try {
                System.out.println("Rebalancer Sending LIST to " + port);

                if (dStoreOut == null) {
                    System.err.println("Cannot send LIST, writer is null");
                    continue;
                }

                dStoreOut.println(Protocol.LIST_TOKEN);

                // Wait for response from the queue
                String msg = msgQueue.poll(timeout, TimeUnit.MILLISECONDS);
                if (msg == null) {
                    System.err.println("Timeout waiting for LIST from Dstore " + port);
                    continue;
                }

                System.out.println("Received from Dstore " + port + ": " + msg);

                if (msg.startsWith(Protocol.LIST_TOKEN)) {
                    String[] parts = msg.split(" ");
                    if (parts.length == 1) {
                        System.out.println(port + " is storing no files");
                        dstoreLists.put(port, new ArrayList<>());
                    } else {
                        List<String> processedFileList = processList(parts[1]);
                        dstoreLists.put(port, processedFileList);
                    }
                }

            } catch (InterruptedException e) {
                System.err.println("Interrupted while waiting for LIST from Dstore " + port);
                Thread.currentThread().interrupt();
            }
        }

        //Get every file and its Dstores
        HashMap<String, List<Integer>> fileLocations = new HashMap<>();

        //Every file
        List<String> files = index.listAsObject();

        //Put each one in list with Dstores
        for (String file : files) {
            fileLocations.put(file, index.getItem(file).getDStores());
        }

        //Get the adds and removes for each dstore
        plannedRebalances = reviseAllocations(dstoreLists, fileLocations, index, dStores);

        //----------------------------------Get a full REBALANCE statement for each dstore----------------------------------
        Map<Integer,String> fullStatements = generateRebalanceStatements();

        //----------------------------------Send the statements----------------------------------
        for (Map.Entry<Integer,String> entry: fullStatements.entrySet()) {
            int dstorePort = entry.getKey();
            String statement = entry.getValue();

            PrintWriter dstoreWriter = dStoreWriters.get(dstorePort);
            BufferedReader dstoreReader = dStoreReaders.get(dstorePort);

            Socket dstoreSocket = dStoreSockets.get(dstorePort);

            if (statement == null) {
                System.out.println("No message to send to " + dstorePort);
            }else if (dstoreWriter == null) {
                System.err.println("No writer found for " + dstorePort);
            }else if (dstoreReader == null) {
                System.err.println("No read found for " + dstorePort);
            }else {
                //Send
                System.out.println("Sending " + statement + " to " + dstorePort);
                dstoreWriter.println(statement);

                //Wait for Complete
                try {
                    //dstoreSocket.setSoTimeout((int) timeout);

                    String response = dstoreMsgQueues.get(dstorePort).poll(timeout, TimeUnit.MILLISECONDS);
                    if (response == null) {
                        System.err.println("Timeout waiting for REBALANCE_COMPLETE from Dstore " + dstorePort);
                        continue;
                    }
                    if (response != null && response.equals(Protocol.REBALANCE_COMPLETE_TOKEN)) {
                        System.out.println("Received REBALANCE_COMPLETE from Dstore " + dstorePort);

                        //Update index
                        Pair<List<String>, List<String>> changes = plannedRebalances.get(dstorePort);
                        if (changes != null) {
                            List<String> adds = changes.first != null ? changes.first : new ArrayList<>();
                            List<String> removes = changes.second != null ? changes.second : new ArrayList<>();
                            updateIndex(dstorePort, adds, removes);
                        } else {
                            System.out.println("No changes to update for Dstore " + dstorePort);
                        }
                    } else {
                        System.err.println("Unexpected response from Dstore " + dstorePort + ": " + response);
                    }

                    // Reset timeout
                    // dStoreSockets.get(dstorePort).setSoTimeout(0);

                    //}catch (IOException e) {
                    //  System.err.println("Error reading from Dstore " + dstorePort + ": " + e.getMessage());
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
        }

        //Reset planned rebalances
        plannedRebalances.clear();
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

    public boolean hasEnoughDstores() { return dStores.size() >= R; }

    public void setRebalancing(boolean value) { isRebalancing = value; }
    public boolean isRebalancing() { return isRebalancing; }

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

            System.out.println("No ongoing operations to handle, starting rebalance");
            setRebalancing(true);

            rebalance();

            setRebalancing(false);

            synchronized (requestQueue) {
                while (!requestQueue.isEmpty()) {
                    Socket socket = requestQueue.poll();
                    new Thread(() -> {
                        try {
                            System.out.println("Creating Request Handler");
                            //requestHandler = new RequestHandler(this, socket);
                            handleRequestLoop(socket);
                        } catch (IOException e) {
                            System.err.println("Error handling queued request: " + e.getMessage());
                        } catch (InterruptedException e) {
                            throw new RuntimeException(e);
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

    public boolean getLock (String _filename) {
        if (!processLocks.containsKey(_filename)) {
            return false;
        }else {
            return processLocks.get(_filename);
        }
    }

    public boolean haveEnoughDstoresJoined() {
        return(dStores.size() >= R);
    }

    //Dstore has crashed/failed
    private void dstoreCrashed(int port) {
        dStores.remove(port);
        Socket socketToRemove = dStoreSockets.get(port);
        PrintWriter writerToRemove = dStoreWriters.get(port);
        BufferedReader readerToRemove = dStoreReaders.get(port);

        try {
            dStoreSockets.remove(socketToRemove);
            if (socketToRemove != null) socketToRemove.close();
            dStoreWriters.remove(writerToRemove);
            if (writerToRemove != null) writerToRemove.close();
            dStoreReaders.remove(readerToRemove);
            if (readerToRemove != null) readerToRemove.close();
        } catch (IOException e) {
            e.printStackTrace();
        }

        // Update index
        index.dstoreCrashed(port);

        // Rebalance to spread files correctly
        safeRebalance();
    }

    public BlockingQueue<String> getDstoreQueue(int port) {
        return dstoreMsgQueues.get(port);
    }


    //-----------------------------------------------------------------------------------------------------------------
    //Rebalance help

    //Get a full REBALANCE statement for each dstore
    private Map<Integer,String> generateRebalanceStatements() {
        //Holds a sender, with list of files and places to send to
        Map<Integer, List<Pair<String,Integer>>> senders = new HashMap<>();
        for (Map.Entry<Integer, Pair<List<String>, List<String>>> port : plannedRebalances.entrySet()) {
            Integer destination = port.getKey();
            List<String> wantedFiles = port.getValue().first;

            if (wantedFiles != null) {
                for (String wantedFile : wantedFiles) {
                    // Get the first store that has the wanted file
                    int sender = index.getItem(wantedFile).getDStores().get(0);

                    // Get the list for this sender, or create a new one
                    senders.computeIfAbsent(sender, k -> new ArrayList<>())
                            .add(new Pair<>(wantedFile, destination));
                }
            }
        }

        //Group the files so we have a list of destinations per file
        Map<Integer, List<Pair<String, List<Integer>>>> groupedSenders = new HashMap<>();
        for (Map.Entry<Integer, List<Pair<String, Integer>>> entry : senders.entrySet()) {
            Integer sender = entry.getKey();
            Map<String, List<Integer>> fileToDestinations = new HashMap<>();

            for (Pair<String, Integer> fileDest : entry.getValue()) {
                String file = fileDest.first;
                Integer dest = fileDest.second;

                fileToDestinations
                        .computeIfAbsent(file, k -> new ArrayList<>())
                        .add(dest);
            }

            // Convert fileToDestinations to list of Pair<String, List<Integer>>
            List<Pair<String, List<Integer>>> groupedList = new ArrayList<>();
            for (Map.Entry<String, List<Integer>> fileEntry : fileToDestinations.entrySet()) {
                groupedList.add(new Pair<>(fileEntry.getKey(), fileEntry.getValue()));
            }

            groupedSenders.put(sender, groupedList);
        }

        //Create the send statements
        Map<Integer, String> sendStatements = new HashMap<>();
        for (Map.Entry<Integer, List<Pair<String, List<Integer>>>> groupedSender : groupedSenders.entrySet())  {
            StringBuilder statement = new StringBuilder();
            int numberOfFilesToSend = groupedSender.getValue().size();
            statement.append(numberOfFilesToSend);

            List<Pair<String, List<Integer>>> sendList = groupedSender.getValue();
            if (sendList != null) {
                for (Pair<String, List<Integer>> pair : sendList) {
                    String filename = pair.first;
                    List<Integer> destinations = pair.second;
                    int destinationsNum = destinations.size();

                    StringBuilder fileToSend = new StringBuilder();
                    fileToSend.append(filename + " " + destinationsNum);

                    for (Integer destination : destinations) {
                        fileToSend.append(" " + destination);
                    }
                    statement.append(" " + fileToSend);
                }
            }

            sendStatements.put(groupedSender.getKey(), String.valueOf(statement));
        }

        //Create the remove statements
        Map<Integer, String> removeStatements = new HashMap<>();
        for (Map.Entry<Integer, Pair<List<String>, List<String>>> port : plannedRebalances.entrySet()) {
            int filesToRemoveCount = 0;
            StringBuilder removeStatement = new StringBuilder();

            List<String> toRemove = port.getValue().second;
            if (toRemove != null) {
                for (String filename : toRemove) {
                    removeStatement.append(" ").append(filename);
                    filesToRemoveCount++;
                }
            }

            removeStatements.put(port.getKey(), filesToRemoveCount + removeStatement.toString());
        }

        //Make a full statement for each Dstore
        Map<Integer,String> fullStatements = new HashMap<>();
        for (Map.Entry<Integer,Integer> dstore : dStores.entrySet()) {
            StringBuilder fullStatement = new StringBuilder();
            fullStatement.append(Protocol.REBALANCE_TOKEN).append(" ");

            // Always include a send part, defaulting to "0"
            fullStatement.append(sendStatements.getOrDefault(dstore.getKey(), "0")).append(" ");

            // Include remove part if any
            fullStatement.append(removeStatements.getOrDefault(dstore.getKey(), "0"));

            fullStatements.put(dstore.getKey(), fullStatement.toString().trim());
        }

        return fullStatements;
    }

    // Takes 4 parameters:
    // dstores - A list of each dstore port and the files it contains
    // files - A list of each file name and the dstores it's stored within
    // index - The current state of the index
    // fileCounts - A list of each dstore port and the number of files it contains
    //
    //The function loop doing shifts, removing a file from a full store, and adding a file to an empty file
    //Once the stores are balanced, it returns the moves necessary to reach the balanced state for each Dstore
    private  Map<Integer, Pair<List<String>, List<String>>> reviseAllocations (HashMap<Integer,List<String>> _dstores, HashMap<String, List<Integer>> _files, Index _index, HashMap<Integer,Integer> _fileCounts) {
        HashMap<Integer,List<String>> tempDstores = _dstores;
        HashMap<String, List<Integer>> tempFiles = _files;
        Index tempIndex = _index;
        HashMap<Integer,Integer> tempFileCounts = _fileCounts;

        Map<Integer, List<String>> filesToSend = new HashMap<>();
        Map<Integer, List<String>> filesToRemove = new HashMap<>();

        while (true) {
            //Find the Dstore with the most files
            int fullestStore = findFullestStore(tempDstores);
            //Find the file within it that's held by the most stores
            String commonestFile = findCommonestFile(tempDstores.get(fullestStore));

            //Remove the most widespread file from the fullest store
            //But first check that file is stored by enough Dstores
            if (commonestFile != null && tempIndex.getItem(commonestFile).getDStores().size() > R) {
                tempDstores.get(fullestStore).remove(commonestFile);
                filesToRemove.computeIfAbsent(fullestStore, k -> new ArrayList<>()).add(commonestFile);
                tempFileCounts.put(fullestStore, tempFileCounts.get(fullestStore) - 1);
            }

            //Find the Dstore with the least files
            int emptyestStore = findEmptyestStore(tempDstores);
            //Find the file with the least Dstores
            String rarestFile = findRarestFile(tempFiles);

            //Add the rarest file to the emptyest store
            //But first check that file won't be over stored
            if(rarestFile != null && tempIndex.getItem(rarestFile).getDStores().size() < R) {
                tempDstores.get(emptyestStore).add(rarestFile);
                filesToSend.computeIfAbsent(emptyestStore, k -> new ArrayList<>()).add(rarestFile);
                tempFileCounts.put(emptyestStore, tempFileCounts.get(emptyestStore) + 1);
            }

            if (commonestFile == null && rarestFile == null) {
                break;
            }

            //Check if there are any under replicated files
            for (String rFile : tempIndex.listAsObject()) {
                int rFileNum = tempIndex.getItem(rFile).getDStores().size();

                if (rFileNum < R) {
                    for (int i = 0; i < (R - rFileNum); i++) {
                        //Find a store that doesn't contain the file

                        //List of dStores ordered by emptyness
                        int[] dstoreList = findEmptyestStoreList(tempDstores);

                        while (true) {
                            //Find a dStore to add the file to
                            for (int dStore : dstoreList) {
                                if (tempIndex.getItem(rFile).getDStores().contains(dStore)) {
                                    tempIndex.getItem(rFile).getDStores().add(dStore);
                                    filesToSend.computeIfAbsent(dStore, k -> new ArrayList<>()).add(rFile);
                                    break;
                                }
                            }
                            break;
                        }
                    }
                }
            }


            //Check if we can stop rebalancing
            if (
                    findMinVal(tempFileCounts) >= calculateLowerBound() &&
                            findMaxVal(tempFileCounts) <= calculateUpperBound()
            ) {
                break;
            }

        }

        Map<Integer, Pair<List<String>, List<String>>> result = new HashMap<>();
        for (Integer port : tempDstores.keySet()) {
            List<String> toSend = filesToSend.getOrDefault(port, new ArrayList<>());
            List<String> toRemove = filesToRemove.getOrDefault(port, new ArrayList<>());
            result.put(port, new Pair<>(toSend, toRemove));
        }

        return result;
    }

    //Finds the Dstore that is holding the most files
    private int findFullestStore(HashMap<Integer,List<String>> _dstores) {
        int fullestStoreSize = Integer.MIN_VALUE;
        int fullestStore = 0;
        for (Map.Entry<Integer, List<String>> dstore : _dstores.entrySet()) {
            if (fullestStoreSize < dstore.getValue().size()) {
                fullestStore = dstore.getKey();
                fullestStoreSize = dstore.getValue().size();
            }
        }
        return fullestStore;
    }

    //Finds the file that is most widespread out of a list of files
    private String findCommonestFile(List<String> _files) {
        String fullestFile = null;
        int fullestFileDstores = 0;
        for (String file : _files) {
            if (index.getItem(file).getDStores().size() > fullestFileDstores) {
                fullestFile = file;
                fullestFileDstores = index.getItem(file).getDStores().size();
            }
        }
        return fullestFile;
    }

    //Finds the Dstore that is holding the least files
    private int findEmptyestStore(HashMap<Integer,List<String>> _dstores) {
        int emptyestStoreSize = Integer.MAX_VALUE;
        int emptyestStore = Integer.MAX_VALUE;

        for (Map.Entry<Integer, List<String>> dstore : _dstores.entrySet()) {
            if (emptyestStoreSize > dstore.getValue().size()) {
                emptyestStoreSize = dstore.getValue().size();
                emptyestStore = dstore.getKey();
            }
        }
        return emptyestStore;
    }

    private int[] findEmptyestStoreList (HashMap<Integer,List<String>> _dstores) {
        HashMap<Integer,List<String>> tempList = _dstores;
        int[] emptyestStoreList = new int[tempList.size()];

        for (int i = 0; i < tempList.size(); i++) {
            emptyestStoreList[i] = findEmptyestStore(tempList);
            tempList.remove(findEmptyestStore(tempList));
        }

        return emptyestStoreList;
    }

    //Finds the file that is held by the least Dstores
    private String findRarestFile(HashMap<String,List<Integer>> _files) {
        String rarestFile = null;
        int rarestFileDstoresNum = Integer.MAX_VALUE;
        for (Map.Entry<String, List<Integer>> file : _files.entrySet()) {
            if (rarestFileDstoresNum > index.getItem(file.getKey()).getDStores().size()) {
                rarestFile = file.getKey();
                rarestFileDstoresNum = index.getItem(file.getKey()).getDStores().size();
            }
        }
        return rarestFile;
    }

    //Find the lower bound on how many files each Dstore should store
    private double calculateLowerBound() {
        int totalFiles = index.getTotalFiles();
        int totalDstores = dStores.size();
        int RFN = (R*totalFiles)/totalDstores;
        return Math.floor(RFN);
    }

    //Find the upper bound on how many files each Dstore should store
    private double calculateUpperBound() {
        int totalFiles = index.getTotalFiles();
        int totalDstores = dStores.size();
        int RFN = (R*totalFiles)/totalDstores;
        return Math.ceil(RFN);
    }

    //Find the number of files the emptyest Dstore is holding
    public Integer findMinVal(HashMap<Integer, Integer> _fileCounts) {
        Integer minKey = null;
        int minValue = Integer.MAX_VALUE;

        for (Map.Entry<Integer, Integer> entry : _fileCounts.entrySet()) {
            if (entry.getValue() < minValue) {
                minValue = entry.getValue();
                minKey = entry.getKey();
            }
        }

        return minValue;
    }

    //Find the number of files the fullest Dstore is holding
    public Integer findMaxVal(HashMap<Integer, Integer> tempFileCounts) {
        Integer maxKey = null;
        int maxValue = Integer.MIN_VALUE;

        for (Map.Entry<Integer, Integer> entry : tempFileCounts.entrySet()) {
            if (entry.getValue() > maxValue) {
                maxValue = entry.getValue();
                maxKey = entry.getKey();
            }
        }

        return maxValue;
    }

    //Update the index with adds and removes
    private void updateIndex(int _port, List<String> _adds, List<String> _removes) {
        if (_adds != null) {
            for (String add : _adds) {
                index.getItem(add).addDStore(_port);
            }
        }
        if (_removes != null) {
            for (String remove : _removes) {
                index.getItem(remove).removeDStore(_port);
            }
        }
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

    //-----------------------------------------------------------------------------------------------------------------
    //Pair
    public class Pair<A, B> {
        public A first;
        public B second;

        public Pair(A first, B second) {
            this.first = first;
            this.second = second;
        }
    }

    //-----------------------------------------------------------------------------------------------------------------
    //Request Handling
    public void handleRequestLoop(Socket incomingSocket) throws IOException, InterruptedException {
        int outgoingPort = incomingSocket.getPort();
        BufferedReader in = new BufferedReader(new InputStreamReader(incomingSocket.getInputStream()));
        PrintWriter out = new PrintWriter(incomingSocket.getOutputStream(), true);
        String msg;

        //Read message and call corresponding method
        while ((msg = in.readLine()) != null) {
            System.out.println("" + "Received: " + msg);

            if (msg == null) {
                System.err.println("Client disconnected before sending full request.");
                return;
            }
            //JOIN
            if (msg.startsWith(Protocol.JOIN_TOKEN)) {
                int dstorePort = Integer.parseInt(msg.split(" ")[1]);

                if (dStores.containsKey(dstorePort)) {
                    System.out.println("Dstore " + dstorePort + " already joined. Closing duplicate connection.");
                    incomingSocket.close();
                    return;
                }

                join(dstorePort, incomingSocket);
                return;
            }
            //STORE
            else if (msg.startsWith(Protocol.STORE_TOKEN)) {
                String[] parts = msg.split(" ");
                String filename = parts[1];
                int filesize = Integer.parseInt(parts[2]);
                while (getLock(filename)) {
                    System.out.println(filename + " is locked, waiting 0.1 seconds");
                    Thread.sleep(100);
                }
                store(filename, filesize, out);
            }
            //LOAD
            else if (msg.startsWith(Protocol.LOAD_TOKEN)) {
                String filename = msg.split(" ")[1];
                while (getLock(filename)) {
                    System.out.println(filename + " is locked, waiting 0.1 seconds");
                    Thread.sleep(100);
                }
                load(filename, out, incomingSocket);
            }
            //RELOAD
            else if (msg.startsWith(Protocol.RELOAD_TOKEN)) {
                String filename = msg.split(" ")[1];
                while (getLock(filename)) {
                    System.out.println(filename + " is locked, waiting 0.1 seconds");
                    Thread.sleep(100);
                }
                reload(filename, out, incomingSocket);
            }
            //REMOVE
            else if (msg.startsWith(Protocol.REMOVE_TOKEN)) {
                String filename = msg.split(" ")[1];
                while (getLock(filename)) {
                    System.out.println(filename + " is locked, waiting 0.1 seconds");
                    Thread.sleep(100);
                }
                remove(filename, out);
            }
            //LIST
            else if (msg.startsWith(Protocol.LIST_TOKEN)) {
                list(out, outgoingPort);
            }
            else if (msg.startsWith(Protocol.REBALANCE_COMPLETE_TOKEN)) {
                System.out.println("Ignored REBALANCE_COMPLETE on client socket");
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
