import java.net.*;
import java.io.*;

public class Controller {
    
    private ServerSocket serverSocket;
    private Socket clientSocket;
    private PrintWriter out;
    private BufferedReader in;

    public void start (int port) throws IOException {
        serverSocket = new ServerSocket(port);
        clientSocket = serverSocket.accept();
        OutputStream outputStream = clientSocket.getOutputStream();
        out = new PrintWriter(outputStream, true);
        InputStream inputStream = clientSocket.getInputStream();
        in = new BufferedReader(new InputStreamReader(inputStream));

        String greeting = in.readLine();

        if ("hello server".equals(greeting)) {
            out.println("hello client");
        }else {
            out.println("unrecognised greeting");
        }
    }

    public void stop() throws IOException {
        in.close();
        out.close();
        clientSocket.close();
        serverSocket.close();
    }

    public static void main(String[] args) throws IOException {
        GreetServer server = new GreetServer();
        server.start(6666);
    }

}
