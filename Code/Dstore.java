import java.net.*;
import java.io.*;
import java.nio.file.Files;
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
                    if (msg.equals("ping")) {
                        logger.info("Received ping from Controller");
                        controllerOut.println("pong");
                        logger.info("Sent pong to Controller");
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
    private void list(PrintWriter clientOut) {
        File folder = new File(fileFolder);
        File[] files = folder.listFiles();

        StringBuilder fileNames = new StringBuilder();
        for (File file : files) {
            if (file.isFile()) {
                fileNames.append(file.getName()).append(" ");
            }
        }

        clientOut.println(Protocol.LIST_TOKEN + " " + fileNames.toString().trim());
    }


}
