import java.io.BufferedReader;
import java.io.IOException;
import java.io.PrintWriter;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.logging.ConsoleHandler;
import java.util.logging.Formatter;
import java.util.logging.LogRecord;

public class Rebalancer {
    //------------------Keep track of what rebalances need to be done
    Map<Integer, Pair<List<String>, List<String>>> plannedRebalances;

    HashMap<Integer,Integer> dStores;
    HashMap<Integer, Socket> dStoreSockets;
    HashMap<Integer, PrintWriter> dStoreWriters;
    HashMap<Integer, BufferedReader> dStoreReaders;
    long timeout;
    Index index;
    int R;

    public Rebalancer(HashMap<Integer,Integer> dStores,
                      HashMap<Integer, Socket> dStoreSockets,
                      HashMap<Integer, PrintWriter> dStoreWriters,
                      HashMap<Integer, BufferedReader> dStoreReaders,
                      long timeout,
                      Index index,
                      int R) {

        //-------------------------Fill in fields passed---------------------------
        this.dStores = dStores;
        this.dStoreSockets = dStoreSockets;
        this.dStoreWriters = dStoreWriters;
        this.dStoreReaders = dStoreReaders;
        this.timeout = timeout;
        this.index = index;
        this.R = R;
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
            BufferedReader dStoreIn = dStoreReaders.get(port);
            Socket socket = dStoreSockets.get(port);

            try {
                //Send Dstore LIST
                System.out.println("Rebalancer Sending LIST to " + port);

                if (dStoreOut == null) {
                    System.err.println("Cannot send LIST, writer is null");
                }else {
                    dStoreOut.println(Protocol.LIST_TOKEN);

                    //Set timeout
                    socket.setSoTimeout((int) timeout);

                    //Receive message
                    String msg = dStoreIn.readLine();
                    System.out.println("Received from Dstore " + port + ": " + msg);

                    if(msg.startsWith(Protocol.LIST_TOKEN)) {
                        //Split the message
                        String[] parts = msg.split(" ");
                        if(parts.length == 1) {
                            System.out.println(port + " is storing no files");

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
                System.err.println("Timeout waiting for LIST from Dstore " + port);
            } catch (IOException e) {
                System.err.println("Error reading LIST from Dstore " + port + ": " + e.getMessage());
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
                    dstoreSocket.setSoTimeout((int) timeout);

                    String response = dstoreReader.readLine();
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
                    dStoreSockets.get(dstorePort).setSoTimeout(0);

                } catch (SocketTimeoutException e) {
                    System.err.println("Timeout waiting for REBALANCE_COMPLETE from Dstore " + dstorePort);
                } catch (IOException e) {
                    System.err.println("Error reading from Dstore " + dstorePort + ": " + e.getMessage());
                }
            }
        }

        //Reset planned rebalances
        plannedRebalances.clear();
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
                        //Find a store that doesnt contain the file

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

}
