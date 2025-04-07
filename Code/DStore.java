import java.net.*;
import java.io.*;

public class DStore {

    private ServerSocket serverSocket;
    private String fileFolder;
    private int controllerPort;

    private Socket controllerSocket;
    private PrintWriter controllerOut;
    private BufferedReader controllerIn;


    public void start(int myPort, int _controllerPort, long timeout, String _fileFolder) throws IOException {
        this.controllerPort = _controllerPort;
        this.fileFolder = _fileFolder;

        //Make folder
        File folder = new File(fileFolder);
        if (!folder.exists()) folder.mkdirs();

        //Communication with controller
        controllerSocket = new Socket("localhost", controllerPort);
        controllerOut = new PrintWriter(controllerSocket.getOutputStream(), true);
        controllerIn = new BufferedReader(new InputStreamReader(controllerSocket.getInputStream()));

        //JOIN Controller
        controllerOut.println(Protocol.JOIN_TOKEN + " " + myPort);

        //Listening to clients
        serverSocket = new ServerSocket(myPort);
        while (true) {
            //Communication with client
            Socket clientSocket = serverSocket.accept();
            BufferedReader clientIn = new BufferedReader(new InputStreamReader(clientSocket.getInputStream()));
            PrintWriter clientOut = new PrintWriter(clientSocket.getOutputStream(), true);

            String msg = clientIn.readLine();

            //STORE
            if (msg != null && msg.startsWith(Protocol.STORE_TOKEN)) {
                String[] parts = msg.split(" ");
                String filename = parts[1];
                int filesize = Integer.parseInt(parts[2]);

                store(filename, filesize, clientOut, clientSocket);
            }

            clientIn.close();
            clientOut.close();
            clientSocket.close();
        }
    }

    public void store (String _filename, long _filesize, PrintWriter clientOut, Socket clientSocket) throws IOException {
        //Send ACK to client
        clientOut.println(Protocol.ACK_TOKEN);

        //Read file
        InputStream inputStream = clientSocket.getInputStream();
        byte[] fileData = inputStream.readNBytes((int) _filesize);

        //Store file in folder
        FileOutputStream fos = new FileOutputStream(new File(fileFolder, _filename));
        fos.write(fileData);
        fos.close();

        //ACK to controller
        controllerOut.println(Protocol.STORE_ACK_TOKEN + " " + _filename);
    }


}
