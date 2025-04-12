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
import java.util.logging.Logger;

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

    //------------------Index
    Index index;

    //------------------Logger
    static Logger logger = Logger.getLogger(HeartbeatScheduler.class.getName());

    public HeartbeatScheduler(HashMap<Integer,Integer> dStores,
                              HashMap<Integer, Socket> dStoreSockets,
                              HashMap<Integer, PrintWriter> dStoreWriters,
                              HashMap<Integer, BufferedReader> dStoreReaders,
                              long timeout,
                              Index index) {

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
                            logger.warning("Socket is closed for Dstore " + port);
                            continue;
                        }

                        logger.info("Sending ping to Dstore");
                        out.println("ping");

                        socket.setSoTimeout((int) timeout);
                        String heartbeatMsg = in.readLine();

                        //Pong from Dstore
                        if ("pong".equals(heartbeatMsg)) {
                            logger.info("Received pong from " + port);
                        } else {
                            logger.warning("Did not receive valid pong from Dstore (was: " + heartbeatMsg + ")");
                            throw new IOException("Invalid pong from Dstore");
                        }
                    } catch (SocketTimeoutException e) {
                        logger.warning("Heartbeat timeout");

                        dStores.remove(port);
                        dStoreSockets.remove(port);
                        dStoreWriters.remove(port);
                        dStoreReaders.remove(port);
                        index.unregister(port);
                        logger.info("Removed unresponsive Dstore: " + port);
                    } catch (IOException e) {
                        logger.warning("IO error during heartbeat: " + e.getMessage());

                        dStores.remove(port);
                        dStoreSockets.remove(port);
                        dStoreWriters.remove(port);
                        dStoreReaders.remove(port);
                        index.unregister(port);
                        logger.info("Removed unresponsive Dstore: " + port);
                    }
                }
            }
        }, 100000, 100000, TimeUnit.MILLISECONDS);
    }

}
