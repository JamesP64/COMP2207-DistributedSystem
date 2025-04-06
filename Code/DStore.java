import java.net.*;
import java.io.*;

public class DStore {

    private ServerSocket serverSocket;
    private Socket controllerSocket;
    private PrintWriter out;
    private BufferedReader in;

    public void start(int _port, int _cport, long _timeout, String _file_folder) throws IOException {
        File folder = new File(_file_folder);
        if (!folder.exists()) folder.mkdirs();

        controllerSocket = new Socket("localhost", _cport);
        out = new PrintWriter(controllerSocket.getOutputStream(), true);
        in = new BufferedReader(new InputStreamReader(controllerSocket.getInputStream()));

        //Join at the start
        out.println("JOIN " + _port);

        serverSocket = new ServerSocket(_port);
    }

}
