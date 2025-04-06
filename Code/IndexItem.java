import java.util.ArrayList;
import java.util.List;

public class IndexItem {

    //Stored in bytes
    private long fileSize;

    private FileState fileState;

    private List<Integer> dStorePorts;

    public IndexItem(long _filesize) {
        this.fileSize = _filesize;
        this.fileState = new FileState();
        dStorePorts = new ArrayList<>();
    }

    //-----------------------------------------------------------------------
    //Methods

    public void nextState() {
        fileState.nextState();
    }

    public void addDStore(int _dStorePort) { dStorePorts.add(_dStorePort); }

    //-----------------------------------------------------------------------
    //Getters

    public long getFileSize() {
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

    public void setFileSize(long fileSize) {
        this.fileSize = fileSize;
    }
}
