import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;


public class Controller {
    
    private ServerSocket serverSocket;
    private BufferedReader in;

    private PrintWriter clientOut;
    private PrintWriter dStoreOut;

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
            Socket incomingSocket = serverSocket.accept();
            in = new BufferedReader(new InputStreamReader(incomingSocket.getInputStream()));
            PrintWriter out = new PrintWriter(incomingSocket.getOutputStream(), true);

            String inputLine = in.readLine();

            //JOIN
            if (inputLine.startsWith(Protocol.JOIN_TOKEN)) {
                dStoreOut = out;

                //Split the message
                String[] parts = inputLine.split(" ");
                int dstorePort = Integer.parseInt(parts[1]);

                //DStore joins
                join(dstorePort);
            }
            //STORE
            else if (inputLine.startsWith(Protocol.STORE_TOKEN)) {
                clientOut = out;

                //Split the message
                String[] parts = inputLine.split(" ");
                String filename = (parts[1]);
                long filesize = Long.parseLong(parts[2]);

                //Store
                store(filename,filesize);

                incomingSocket.close();
            }
            else {
                incomingSocket.close();
            }
        }
    }

    //JOIN
    public void join(int _port) {
        dStorePort = _port;
    }

    //STORE
    //TODO: Update with multiple stores
    public void store(String _filename, long _filesize) throws IOException {
        //Index updated with store_in_progress
        index.addItem(_filename,_filesize);
        index.getItem(_filename).addDStore(dStorePort);

        //Tell client what DStores to store to
        clientOut.println(Protocol.STORE_TO_TOKEN + " " + dStorePort);

        //Wait for DStore ACK
        Socket dStoreACKSocket = serverSocket.accept();
        BufferedReader dStoreACKIn = new BufferedReader(new InputStreamReader(dStoreACKSocket.getInputStream()));
        String dStoreACKmsg = dStoreACKIn.readLine();

        //ACK from DStore
        if (dStoreACKmsg.startsWith(Protocol.STORE_ACK_TOKEN)) {
            //Update index
            index.getItem(_filename).nextState();

            // Send store complete to client
            clientOut.println(Protocol.STORE_COMPLETE_TOKEN);
        }

        dStoreACKSocket.close();
        dStoreACKIn.close();
    }

}
