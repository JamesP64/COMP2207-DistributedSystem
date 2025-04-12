import java.net.*;
import java.io.*;
import java.nio.file.Files;
import java.sql.Array;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.logging.Logger;

public class Dstore {

    //-----------------------------------------------------------------------------------------------------------------
    //Fields
    private ServerSocket serverSocket;
    private String fileFolder;
    private int controllerPort;
    private Socket controllerSocket;
    private PrintWriter controllerOut;
    private BufferedReader controllerIn;
    private int myPort;

    //Logger
    private static final Logger logger = Logger.getLogger(Dstore.class.getName());

    //Schedule for heartbeat
    private ScheduledExecutorService scheduler;

    //-----------------------------------------------------------------------------------------------------------------
    //Main
    public static void main(String[] args) {
        try {
            int port = Integer.parseInt(args[0]);
            int controllerPort = Integer.parseInt(args[1]);
            long timeout = Long.parseLong(args[2]);
            String fileFolder = args[3];

            Dstore dstore = new Dstore();
            dstore.start(port, controllerPort, timeout, fileFolder);
        } catch (NumberFormatException e) {
            System.out.println("Invalid argument format. Ports and timeout must be numbers.");
        } catch (IOException e) {
            System.out.println("Failed to start Dstore: " + e.getMessage());
            e.printStackTrace();
        }
    }

    //-----------------------------------------------------------------------------------------------------------------
    //Start
    public void start(int _myPort, int _controllerPort, long timeout, String _fileFolder) throws IOException {
        this.controllerPort = _controllerPort;
        this.fileFolder = _fileFolder;
        this.myPort = _myPort;

        //Make folder
        File folder = new File(fileFolder);
        if (!folder.exists()) folder.mkdirs();

        //Communication with controller
        controllerSocket = new Socket("localhost", controllerPort);
        controllerOut = new PrintWriter(controllerSocket.getOutputStream(), true);
        controllerIn = new BufferedReader(new InputStreamReader(controllerSocket.getInputStream()));

        //JOIN Controller
        logger.info("Sending " + Protocol.JOIN_TOKEN + " to Controller");
        controllerOut.println(Protocol.JOIN_TOKEN + " " + myPort);

        // Start a thread to listen to controller messages (e.g., heartbeat)
        new Thread(() -> {
            try {
                String msg;
                while ((msg = controllerIn.readLine()) != null) {
                    logger.info("Received from Controller: " + msg);

                    if (msg.equals("ping")) {
                        controllerOut.println("pong");
                        logger.info("Sent pong to Controller");
                    } else if (msg.startsWith(Protocol.LIST_TOKEN)) {
                        logger.info("Received " + Protocol.LIST_TOKEN + " from Controller");
                        list(controllerOut);
                    } else if (msg.startsWith(Protocol.REBALANCE_TOKEN)) {
                        logger.info("Received " + Protocol.REBALANCE_TOKEN + " from Controller");
                        rebalance(msg);
                    } else if (msg.startsWith(Protocol.REMOVE_TOKEN)) {
                        logger.info("Received " + Protocol.REMOVE_TOKEN + " from Controller");
                        String[] parts = msg.split(" ");
                        remove(parts[1]);
                    } else {
                        logger.warning("Unknown message from Controller: " + msg);
                    }
                }
            } catch (IOException e) {
                logger.warning("Lost connection to Controller: " + e.getMessage());
            }
        }).start();


        //Listening to clients
        serverSocket = new ServerSocket(myPort);
        while (true) {
            //Communication with client
            Socket clientSocket = serverSocket.accept();
            BufferedReader clientIn = new BufferedReader(new InputStreamReader(clientSocket.getInputStream()));
            PrintWriter clientOut = new PrintWriter(clientSocket.getOutputStream(), true);

            String msg = clientIn.readLine();

            //STORE
            if (msg.startsWith(Protocol.STORE_TOKEN)) {
                logger.info("Received " + Protocol.STORE_TOKEN + " from Client");
                String[] parts = msg.split(" ");
                String filename = parts[1];
                int filesize = Integer.parseInt(parts[2]);

                store(filename, filesize, clientOut, clientSocket);
            }
            //LOAD
            else if (msg.startsWith(Protocol.LOAD_DATA_TOKEN)) {
                logger.info("Received " + Protocol.LOAD_DATA_TOKEN + " from Client");
                String[] parts = msg.split(" ");
                String filename = parts[1];

                load(filename, clientOut, clientSocket);
            }
            //REMOVE
            else if (msg.startsWith(Protocol.REMOVE_TOKEN)) {
                logger.info("Received " + Protocol.REMOVE_TOKEN + " from Controller");

                String[] parts = msg.split(" ");
                String filename = parts[1];

                remove(filename);
            }
            //LIST
            else if (msg.startsWith(Protocol.LIST_TOKEN)) {
                logger.info("Received " + Protocol.LIST_TOKEN + " from Controller");

                list(clientOut);
            }
            //REBALANCE
            else if (msg.startsWith(Protocol.REBALANCE_TOKEN)) {
                logger.info("Received " + Protocol.REBALANCE_TOKEN + " from Controller");

                rebalance(msg);
            }
            // REBALANCE_STORE
            else if (msg.startsWith(Protocol.REBALANCE_STORE_TOKEN)) {
                logger.info("Received " + Protocol.REBALANCE_STORE_TOKEN + " from another Dstore");

                String[] parts = msg.split(" ");
                String filename = parts[1];
                int filesize = Integer.parseInt(parts[2]);

                clientOut.println("ACK");

                receiveFile(filename, filesize, clientSocket);
            }
            else {
                logger.severe("Ignored message: " + msg);
            }

            clientIn.close();
            clientOut.close();
            clientSocket.close();
        }
    }

    //-----------------------------------------------------------------------------------------------------------------
    //Operations

    //STORE
    private void store (String _filename, long _filesize, PrintWriter clientOut, Socket clientSocket) throws IOException {
        //Send ACK to client
        logger.info("Sending " + Protocol.ACK_TOKEN + " to Client");
        clientOut.println(Protocol.ACK_TOKEN);

        //Read file
        InputStream inputStream = clientSocket.getInputStream();
        byte[] fileData = inputStream.readNBytes((int) _filesize);

        //Store file in folder
        logger.info("Storing " + _filename);
        FileOutputStream fos = new FileOutputStream(new File(fileFolder, _filename));
        fos.write(fileData);
        fos.close();

        //ACK to controller
        logger.info("Sending " + Protocol.STORE_ACK_TOKEN + " to Controller");
        controllerOut.println(Protocol.STORE_ACK_TOKEN + " " + _filename);
    }

    //LOAD
    private void load(String _filename, PrintWriter clientOut, Socket clientSocket) throws IOException {
        File file = new File(fileFolder, _filename);
        if (file.exists()) {
            logger.info("Writing file to client");
            byte[] fileBytes = Files.readAllBytes(file.toPath());
            OutputStream dataOut = clientSocket.getOutputStream();
            dataOut.write(fileBytes);
            dataOut.flush();
        }else {
            //If Dstore does not have the requested file
            // - Simply close the socket with the Client
            clientSocket.close();
        }
    }

    //REMOVE
    private void remove(String _filename) {
        logger.info("Deleting " + _filename);
        File removeFile = new File(_filename);

        if (!removeFile.exists()) {
            logger.warning("Dstore cannot find file to remove");

            controllerOut.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN + " " + _filename);
        } else if (removeFile.delete()) {
            logger.info("Deleted " + _filename);

            controllerOut.println(Protocol.REMOVE_ACK_TOKEN + " " + _filename);
        }else {
            logger.warning("Couldn't delete " + _filename);
        }
    }

    //LIST
    private void list(PrintWriter out) {
        File folder = new File(fileFolder);
        File[] files = folder.listFiles();

        StringBuilder fileNames = new StringBuilder();
        for (File file : files) {
            if (file.isFile()) {
                fileNames.append(file.getName()).append(" ");
            }
        }

        logger.info("Sending " + Protocol.LIST_TOKEN + " " + fileNames.toString().trim());
        out.println(Protocol.LIST_TOKEN + " " + fileNames.toString().trim());
    }

    //REBALANCE
    private void rebalance(String _message) {
        //----------------Cut off token----------------
        _message.replace("REBALANCE ", "");

        Map<String, int[]> sendMap = new HashMap<>();
        String[] removeArr;

        //----------------Parse where to send files----------------
        if (_message.charAt(0) == 0) {
            _message.replace("0 ", "");
            logger.info("No files to send");
        } else {
            //Parse number of files to send
            int numFilesToSend = _message.charAt(0);
            _message.replace(numFilesToSend + " ", "");

            for (int i = 0; i < numFilesToSend; i++) {
                //Parse filename
                String filename = _message.split(" ", 2)[0];
                _message.replace(filename + "", "");

                //Parse number of destinations
                int numDestinations = Integer.parseInt(_message.split(" ", 2)[0]);
                _message.replace(numDestinations + "", "");
                //Create array of destinations
                int[] destArr = new int[numDestinations];

                //Populate array by parsing destinations
                for (int j = 0; j < numDestinations; j++) {
                    int destination = Integer.parseInt(_message.split(" ", 2)[0]);
                    _message.replace(destination + "", "");

                    destArr[j] = destination;
                }

                //Add file to sendMap
                sendMap.put(filename,destArr);

            }

            //----------------Send files to other DStores----------------
            for (Map.Entry<String, int[]> entry : sendMap.entrySet()) {
                String filename = entry.getKey();
                int[] destinations = entry.getValue();

                File file = new File(fileFolder, filename);

                // Send to each destination DStore
                for (int port : destinations) {
                    try {
                        sendFileToDStore(file, port);
                    } catch (IOException e) {
                        System.err.println("Failed to send file " + filename + " to DStore " + port + ": " + e.getMessage());
                    }
                }
            }
        }

        //----------------Parse which files to remove----------------
        int numFilesToRemove = _message.charAt(0);
        if (numFilesToRemove == 0) {
            logger.info("No files to remove");
        }else {
            _message.replace(numFilesToRemove + " ", "");
            //Array that contains the files to remove
            removeArr = new String[numFilesToRemove];
            for (int i = 0; i < numFilesToRemove; i++) {
                String filename = (_message.split(" ", 2)[0]);
                _message.replace(filename + "", "");

                removeArr[i] = filename;
            }

            //----------------Remove the files----------------
            for (String filename : removeArr) {
                File file = new File(fileFolder, filename);
                file.delete();
            }
        }

        //----------------Tell controller remove is complete----------------
        controllerOut.println(Protocol.REBALANCE_COMPLETE_TOKEN);

    }

    //RECEIVE
    private void receiveFile(String _filename, long _filesize, Socket socket) throws IOException {
        InputStream in = socket.getInputStream();
        File file = new File(fileFolder, _filename);
        FileOutputStream fileOut = new FileOutputStream(file);

        byte[] buffer = new byte[4096];
        int bytesRead;
        int totalRead = 0;

        while (totalRead < _filesize && (bytesRead = in.read(buffer)) != -1) {
            fileOut.write(buffer, 0, bytesRead);
            totalRead += bytesRead;
        }

        fileOut.close();
        logger.info("File " + _filename + " received and saved.");
    }

    private void sendFileToDStore(File file, int port) throws IOException {
        Socket socket = new Socket("localhost", port);
        OutputStream out = socket.getOutputStream();
        BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
        PrintWriter writer = new PrintWriter(out, true);

        writer.println(Protocol.REBALANCE_STORE_TOKEN + " " + file.getName() + " " + file.length());

        String response = in.readLine();
        if (!"ACK".equals(response)) {
            System.err.println("Did not receive ACK from DStore " + port + ", got: " + response);
            socket.close();
            return;
        }

        FileInputStream fileIn = new FileInputStream(file);
        byte[] buffer = new byte[4096];
        int count;
        while ((count = fileIn.read(buffer)) > 0) {
            out.write(buffer, 0, count);
        }

        fileIn.close();
        socket.close();
    }









}
