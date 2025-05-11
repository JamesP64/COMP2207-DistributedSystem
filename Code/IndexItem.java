import java.util.ArrayList;
import java.util.List;

public class IndexItem {

    //Stored in bytes
    private int fileSize;

    private FileState fileState;

    private List<Integer> dStorePorts;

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
        System.out.println("Adding Dstore " + _dStorePort + " to index item");
        dStorePorts.add(_dStorePort);
    }

    public void removeDStore(int _dStorePort) {
        System.out.println("Removing Dstore " + _dStorePort + " from index item");
        dStorePorts.remove(Integer.valueOf(_dStorePort));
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
        System.out.println("Setting file size to " + fileSize);
        this.fileSize = fileSize;
    }
}
