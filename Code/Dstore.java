import java.net.*;
import java.io.*;
import java.nio.file.Files;
import java.sql.Array;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;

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

        //Delete current contents
        File[] existingFiles = folder.listFiles();
        if (existingFiles != null) {
            for (File file : existingFiles) {
                file.delete();
            }
        }


        //Communication with controller
        controllerSocket = new Socket("localhost", controllerPort);
        controllerOut = new PrintWriter(controllerSocket.getOutputStream(), true);
        controllerIn = new BufferedReader(new InputStreamReader(controllerSocket.getInputStream()));

        //JOIN Controller
        System.out.println("Sending " + Protocol.JOIN_TOKEN + " to Controller");
        controllerOut.println(Protocol.JOIN_TOKEN + " " + myPort);

        // Start a thread to listen to controller messages (e.g., heartbeat)
        new Thread(() -> {
            try {
                String msg;
                while ((msg = controllerIn.readLine()) != null) {
                    System.out.println("Received from Controller: " + msg);

                    if (msg.equals("ping")) {
                        controllerOut.println("pong");
                        System.out.println("Sent pong to Controller");
                    } else if (msg.startsWith(Protocol.LIST_TOKEN)) {
                        System.out.println("Received " + Protocol.LIST_TOKEN + " from Controller");
                        list(controllerOut);
                    } else if (msg.startsWith(Protocol.REBALANCE_TOKEN)) {
                        System.out.println("Received " + Protocol.REBALANCE_TOKEN + " from Controller");
                        rebalance(msg);
                    } else if (msg.startsWith(Protocol.REMOVE_TOKEN)) {
                        System.out.println("Received " + Protocol.REMOVE_TOKEN + " from Controller");
                        String[] parts = msg.split(" ");
                        remove(parts[1]);
                    } else {
                        System.err.println("Unknown message from Controller: " + msg);
                    }
                }
            } catch (IOException e) {
                System.err.println("Lost connection to Controller: " + e.getMessage());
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
                System.out.println("Received " + Protocol.STORE_TOKEN + " from Client");
                String[] parts = msg.split(" ");
                String filename = parts[1];
                int filesize = Integer.parseInt(parts[2]);

                store(filename, filesize, clientOut, clientSocket);
            }
            //LOAD
            else if (msg.startsWith(Protocol.LOAD_DATA_TOKEN)) {
                System.out.println("Received " + Protocol.LOAD_DATA_TOKEN + " from Client");
                String[] parts = msg.split(" ");
                String filename = parts[1];

                load(filename, clientOut, clientSocket);
            }
            //REMOVE
            else if (msg.startsWith(Protocol.REMOVE_TOKEN)) {
                System.out.println("Received " + Protocol.REMOVE_TOKEN + " from Controller");

                String[] parts = msg.split(" ");
                String filename = parts[1];

                remove(filename);
            }
            //LIST
            else if (msg.startsWith(Protocol.LIST_TOKEN)) {
                System.out.println("Received " + Protocol.LIST_TOKEN + " from Controller");

                list(clientOut);
            }
            //REBALANCE
            else if (msg.startsWith(Protocol.REBALANCE_TOKEN)) {
                System.out.println("Received " + Protocol.REBALANCE_TOKEN + " from Controller");

                rebalance(msg);
            }
            // REBALANCE_STORE
            else if (msg.startsWith(Protocol.REBALANCE_STORE_TOKEN)) {
                System.out.println("Received " + Protocol.REBALANCE_STORE_TOKEN + " from another Dstore");

                String[] parts = msg.split(" ");
                String filename = parts[1];
                int filesize = Integer.parseInt(parts[2]);

                clientOut.println("ACK");

                receiveFile(filename, filesize, clientSocket);
            }
            else {
                System.err.println("Ignored message: " + msg);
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
        System.out.println("Sending " + Protocol.ACK_TOKEN + " to Client");
        clientOut.println(Protocol.ACK_TOKEN);

        //Read file
        InputStream inputStream = clientSocket.getInputStream();
        byte[] fileData = inputStream.readNBytes((int) _filesize);

        //Store file in folder
        System.out.println("Storing " + _filename);
        FileOutputStream fos = new FileOutputStream(new File(fileFolder, _filename));
        fos.write(fileData);
        fos.close();

        //ACK to controller
        System.out.println("Sending " + Protocol.STORE_ACK_TOKEN + " to Controller");
        controllerOut.println(Protocol.STORE_ACK_TOKEN + " " + _filename);
    }

    //LOAD
    private void load(String _filename, PrintWriter clientOut, Socket clientSocket) throws IOException {
        File file = new File(fileFolder, _filename);
        if (file.exists()) {
            System.out.println("Writing file to client");
            byte[] fileBytes = Files.readAllBytes(file.toPath());
            OutputStream dataOut = clientSocket.getOutputStream();
            dataOut.write(fileBytes);
            dataOut.flush();
        }else {
            //If Dstore does not have the file
            clientSocket.close();
        }
    }

    //REMOVE
    private void remove(String _filename) {
        System.out.println("Deleting " + _filename);
        File removeFile = new File(fileFolder, _filename);

        if (!removeFile.exists()) {
            System.err.println("Dstore cannot find file to remove");

            controllerOut.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN + " " + _filename);
        } else if (removeFile.delete()) {
            System.out.println("Deleted " + _filename);

            controllerOut.println(Protocol.REMOVE_ACK_TOKEN + " " + _filename);
        }else {
            System.err.println("Couldn't delete " + _filename);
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

        System.out.println("Sending " + Protocol.LIST_TOKEN + " " + fileNames.toString().trim());
        out.println(Protocol.LIST_TOKEN + " " + fileNames.toString().trim());
    }

    //REBALANCE
    private void rebalance(String _message) {
        //----------------Cut off token----------------
        _message = _message.replace("REBALANCE ", "").trim();

        //----------------Split into tokens----------------
        String[] tokens = _message.split(" ");
        int index = 0;

        Map<String, int[]> sendMap = new HashMap<>();

        //----------------Parse where to send files-----------------
        int numToSend = Integer.parseInt(tokens[index++]);
        for (int i = 0; i < numToSend; i++) {
            String filename = tokens[index++];
            int numDest = Integer.parseInt(tokens[index++]);
            int[] destinations = new int[numDest];
            for (int j = 0; j < numDest; j++) {
                destinations[j] = Integer.parseInt(tokens[index++]);
            }
            sendMap.put(filename, destinations);
        }

        //----------------Send files to other DStores----------------
        for (Map.Entry<String, int[]> entry : sendMap.entrySet()) {
            File file = new File(fileFolder, entry.getKey());
            // Send to each destination DStore
            for (int port : entry.getValue()) {
                try {
                    sendFileToDStore(file, port);
                } catch (IOException e) {
                    System.err.println("Failed to send file " + file.getName() + " to Dstore " + port + ": " + e.getMessage());
                }
            }
        }

        //----------------Parse which files to remove----------------
        int numToRemove = Integer.parseInt(tokens[index++]);
        //----------------Remove the files----------------
        for (int i = 0; i < numToRemove; i++) {
            String filename = tokens[index++];
            File file = new File(fileFolder, filename);
            if (file.delete()) {
                System.out.println("Deleted file: " + filename);
            } else {
                System.err.println("Failed to delete file: " + filename);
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
        System.out.println("File " + _filename + " received and saved.");
    }


    //-----------------------------------------------------------------------------------------------------------------
    //Misc Methods

    //Send a file to another DStore
    private void sendFileToDStore(File file, int port) throws IOException {
        Socket socket = new Socket("localhost", port);
        OutputStream out = socket.getOutputStream();
        BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
        PrintWriter writer = new PrintWriter(out, true);

        writer.println(Protocol.REBALANCE_STORE_TOKEN + " " + file.getName() + " " + file.length());

        String response = in.readLine();
        if (!response.equals("ACK")) {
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
