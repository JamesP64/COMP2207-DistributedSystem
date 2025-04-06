import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;

public class Controller {
    
    private ServerSocket serverSocket;
    private Socket clientSocket;
    private PrintWriter out;
    private BufferedReader in;

    private Index index;
    private int R;
    private long timeout;
    private long rebalance_factor;
    private int dStorePort;

    public void start (int _port, int _R, long _timeout, long _rebalance_period) throws IOException {
        //Sockets
        serverSocket = new ServerSocket(_port);

        //Resources
        index = new Index();
        this.R = _R;
        this.timeout = _timeout;
        this.rebalance_factor = _rebalance_period;


        while (true) {
            Socket dstoreSocket = serverSocket.accept();

            BufferedReader in = new BufferedReader(new InputStreamReader(dstoreSocket.getInputStream()));
            PrintWriter out = new PrintWriter(dstoreSocket.getOutputStream(), true);
            String message = in.readLine();

            //JOIN
            if (message.startsWith(Protocol.JOIN_TOKEN)) {
                //Split the message
                String[] parts = message.split(" ");
                int dstorePort = Integer.parseInt(parts[1]);

                //DStore joins
                join(dstorePort);
            }
            //STORE
            else if (message.startsWith(Protocol.STORE_TOKEN)) {
                //Split the message
                String[] parts = message.split(" ");
                String filename = (parts[1]);
                long filesize = Long.parseLong(parts[2]);

                //Store
                store(filename,filesize,out);
            }

            dstoreSocket.close();
        }
    }

    //JOIN
    public void join(int _port) {
        dStorePort = _port;
    }

    //STORE
    //TODO: Update with multiple stores
    public void store(String _filename, long _filesize, PrintWriter out) {
        //Index updated with store_in_progress
        index.addItem(_filename,_filesize);
        index.getItem(_filename).addDStore(dStorePort);

        out.println(Protocol.STORE_TO_TOKEN + " " + dStorePort);
    }

    //STOP
    public void stop() throws IOException {
        in.close();
        out.close();
        clientSocket.close();
        serverSocket.close();
    }

}
