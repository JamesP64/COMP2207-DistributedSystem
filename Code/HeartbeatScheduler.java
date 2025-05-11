import java.io.BufferedReader;
import java.io.IOException;
import java.io.PrintWriter;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class HeartbeatScheduler {

    //------------------Schedule for heartbeat
    private ScheduledExecutorService heartbeatScheduler;
    long timeout;

    //------------------Dstore Communication
    //Map with Dstore ports and file counts
    private HashMap<Integer,Integer> dStores;
    //Maps to hold Dstore resources
    private HashMap<Integer, Socket> dStoreSockets;
    private HashMap<Integer, PrintWriter> dStoreWriters;
    private HashMap<Integer, BufferedReader> dStoreReaders;

    Controller controller;

    //------------------Index
    Index index;

    public HeartbeatScheduler(Controller controller, HashMap<Integer,Integer> dStores,
                              HashMap<Integer, Socket> dStoreSockets,
                              HashMap<Integer, PrintWriter> dStoreWriters,
                              HashMap<Integer, BufferedReader> dStoreReaders,
                              long timeout,
                              Index index) {

        this.controller = controller;
        this.dStores = dStores;
        this.dStoreSockets = dStoreSockets;
        this.dStoreWriters = dStoreWriters;
        this.dStoreReaders = dStoreReaders;
        this.timeout = timeout;
        this.index = index;
    }

    public void beat() {
        //-------------------------------------------------------------Heartbeat, to make sure Controller is still connected to Dstores
        heartbeatScheduler = Executors.newScheduledThreadPool(1);
        heartbeatScheduler.scheduleAtFixedRate(new Runnable() {
            @Override
            public void run() {
                for (Map.Entry<Integer, Socket> entry : dStoreSockets.entrySet()) {
                    int port = entry.getKey();
                    Socket socket = entry.getValue();
                    PrintWriter out = dStoreWriters.get(port);
                    BufferedReader in = dStoreReaders.get(port);

                    //Send ping to every DStore
                    try {
                        if (socket.isClosed()) {
                            System.err.println("Socket is closed for Dstore " + port);
                            continue;
                        }

                        System.out.println("Sending ping to Dstore");
                        out.println("ping");

                        socket.setSoTimeout((int) timeout);
                        String heartbeatMsg = in.readLine();

                        //Pong from Dstore
                        if ("pong".equals(heartbeatMsg)) {
                            System.out.println("Received pong from " + port);
                        } else {
                            System.err.println("Did not receive valid pong from Dstore (was: " + heartbeatMsg + ")");
                            throw new IOException("Invalid pong from Dstore");
                        }
                    } catch (SocketTimeoutException e) {
                        System.err.println("Heartbeat timeout");

                        dStores.remove(port);
                        dStoreSockets.remove(port);
                        dStoreWriters.remove(port);
                        dStoreReaders.remove(port);
                        index.unregister(port);
                        controller.safeRebalance();
                        System.out.println("Removed unresponsive Dstore: " + port);
                    } catch (IOException e) {
                        System.err.println("IO error during heartbeat: " + e.getMessage());

                        dStores.remove(port);
                        dStoreSockets.remove(port);
                        dStoreWriters.remove(port);
                        dStoreReaders.remove(port);
                        index.unregister(port);
                        controller.safeRebalance();
                        System.out.println("Removed unresponsive Dstore: " + port);
                    }
                }
                controller.updateStores(dStores,dStoreSockets,dStoreWriters,dStoreReaders);
            }
        }, timeout, timeout, TimeUnit.MILLISECONDS);
    }

}
