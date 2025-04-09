import java.util.ArrayList;
import java.util.List;
import java.util.logging.Logger;

public class IndexItem {

    //Stored in bytes
    private int fileSize;

    private FileState fileState;

    private List<Integer> dStorePorts;

    private static final Logger logger = Logger.getLogger(IndexItem.class.getName());

    public IndexItem(int _filesize) {
        this.fileSize = _filesize;
        this.fileState = new FileState();
        dStorePorts = new ArrayList<>();
    }

    //-----------------------------------------------------------------------
    //Methods

    public void nextState() {
        fileState.nextState();
    }

    public void addDStore(int _dStorePort) {
        logger.info("Adding Dstore " + _dStorePort + " to index item");
        dStorePorts.add(_dStorePort);
    }

    public void removeDStore(int _dStorePort) {
        logger.info("Removing Dstore " + _dStorePort + " from index item");
        dStorePorts.remove(_dStorePort);
    }


    //-----------------------------------------------------------------------
    //Getters

    public int getFileSize() {
        return fileSize;
    }

    public FileState getFileState() {
        return fileState;
    }

    public List<Integer> getDStores() {
        return dStorePorts;
    }

    //-----------------------------------------------------------------------
    //Setters

    public void setFileSize(int fileSize) {
        logger.info("Setting file size to " + fileSize);
        this.fileSize = fileSize;
    }
}
