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
    private long rebalance_period;

    //Map with Dstore ports and file counts
    private HashMap<Integer,Integer> dStores;

    //Maps to hold Dstore resources
    private HashMap<Integer, Socket> dStoreSockets = new HashMap<>();
    private HashMap<Integer, PrintWriter> dStoreWriters = new HashMap<>();
    private HashMap<Integer, BufferedReader> dStoreReaders = new HashMap<>();

    //Keeping track of ports that have been selected for a load operation
    private List<Integer> portsFromLastLoad;

    //Keep track of what rebalances need to be done
    Map<Integer, Pair<List<String>, List<String>>> plannedRebalances;

    //Queue requests during rebalance
    private volatile boolean isRebalancing = false;
    private Queue<Socket> requestQueue = new LinkedList<>();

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
                    if (dStores.size() >= R) {
                        rebalance();
                    }
                } catch (Exception e) {
                    logger.severe("Exception during rebalance: " + e.getMessage());
                }
            }
        }, rebalance_period, rebalance_period, TimeUnit.MILLISECONDS);

        //Heartbeat, to make sure Controller is still connected to Dstores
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
                            logger.warning("Socket is closed for Dstore " + port);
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
            logger.info("Waiting for " + R + " Dstores to join");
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

            if (isRebalancing) {
                logger.info("Rebalance in progress. Queuing request.");
                requestQueue.add(incomingSocket);
            } else {
                handleRequest(incomingSocket);
            }
        }
    }

    private void handleRequest(Socket incomingSocket) throws IOException {
        BufferedReader in = new BufferedReader(new InputStreamReader(incomingSocket.getInputStream()));
        PrintWriter out = new PrintWriter(incomingSocket.getOutputStream(), true);
        String msg = in.readLine();;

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
        //Checking if enough Dstores have joined
        else if (dStores.size() < R) {
            clientOut.println(Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN);
        }else {
            //Select Dstores
            ArrayList<Integer> emptyestStores = getEmptyestDStores();
            String ports = listToStatement(emptyestStores);

            //Tell client what Dstores to store to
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
        //First check if enough Dstores joined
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
        //First check if enough Dstores joined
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
    private void rebalance() throws IOException {
        //----------------------------------Before stuff----------------------------------
        //Reset ports from last load command
        portsFromLastLoad.clear();
        //Ensure other things are blocked
        isRebalancing = true;

        //----------------------------------Plan the Actions needed to rebalance stores----------------------------------
        HashMap<Integer, List <String>> dstoreLists = new HashMap<>();

        for (Map.Entry<Integer, Integer> entry : dStores.entrySet()) {
            int port = entry.getKey();
            PrintWriter dStoreOut = dStoreWriters.get(port);
            BufferedReader dStoreIn = dStoreReaders.get(port);
            Socket socket = dStoreSockets.get(port);

            try {
                //Send Dstore LIST
                logger.info("Sending LIST to " + port);

                if (dStoreOut == null) {
                    logger.warning("Cannot send LIST, writer is null");
                }else {
                    dStoreOut.println(Protocol.LIST_TOKEN);

                    //Set timeout
                    socket.setSoTimeout((int) timeout);

                    //Receive message
                    String msg = dStoreIn.readLine();
                    logger.info("Received from Dstore " + port + ": " + msg);

                    if(msg.startsWith(Protocol.LIST_TOKEN)) {
                        //Split the message
                        String[] parts = msg.split(" ");
                        if(parts.length == 1) {
                            logger.info(port + " is storing no files");

                            //Save the Dstore and an empty list
                            dstoreLists.put(port, new ArrayList<>());
                        }else {
                            String file_list = parts[1];

                            //Process space seperated list into actual list
                            List<String> processedFileList = processList(file_list);

                            //Save the Dstore and it's file list
                            dstoreLists.put(port,processedFileList);
                        }
                    }

                    //Reset Timeout
                    socket.setSoTimeout(0);
                }
            } catch (SocketTimeoutException e) {
                logger.warning("Timeout waiting for LIST from Dstore " + port);
            } catch (IOException e) {
                logger.warning("Error reading LIST from Dstore " + port + ": " + e.getMessage());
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
                logger.info("No message to send to " + dstorePort);
            }else if (dstoreWriter == null) {
                logger.warning("No writer found for " + dstorePort);
            }else if (dstoreReader == null) {
                logger.warning("No read found for " + dstorePort);
            }else {
                //Send
                logger.info("Sending " + statement + " to " + dstorePort);
                dstoreWriter.println(statement);

                //Wait for Complete
                try {
                    dstoreSocket.setSoTimeout((int) timeout);

                    String response = dstoreReader.readLine();
                    if (response != null && response.equals(Protocol.REBALANCE_COMPLETE_TOKEN)) {
                        logger.info("Received REBALANCE_COMPLETE from Dstore " + dstorePort);

                        //Update index
                        Pair<List<String>, List<String>> changes = plannedRebalances.get(dstorePort);
                        if (changes != null) {
                            List<String> adds = changes.first != null ? changes.first : new ArrayList<>();
                            List<String> removes = changes.second != null ? changes.second : new ArrayList<>();
                            updateIndex(dstorePort, adds, removes);
                        } else {
                            logger.info("No changes to update for Dstore " + dstorePort);
                        }
                    } else {
                        logger.warning("Unexpected response from Dstore " + dstorePort + ": " + response);
                    }

                    // Reset timeout
                    dStoreSockets.get(dstorePort).setSoTimeout(0);

                } catch (SocketTimeoutException e) {
                    logger.warning("Timeout waiting for REBALANCE_COMPLETE from Dstore " + dstorePort);
                } catch (IOException e) {
                    logger.warning("Error reading from Dstore " + dstorePort + ": " + e.getMessage());
                }
            }
        }

        //----------------------------------After Stuff----------------------------------
        //Reset planned rebalances
        plannedRebalances.clear();

        //Unblock other requests
        isRebalancing = false;

        //Process queued requests
        while (!requestQueue.isEmpty()) {
            Socket socket = requestQueue.poll();
            handleRequest(socket);
        }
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
                index.getItem(add).removeDStore(_port);
            }
        }
        if (_removes != null) {
            for (String remove : _removes) {
                index.getItem(remove).removeDStore(_port);
            }
        }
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





}
