import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Logger;

public class Index {

    private HashMap<String, IndexItem> index;

    //Logger
    private static final Logger logger = Logger.getLogger(Index.class.getName());

    public Index() {
        index = new HashMap<>();
    }

    //Returns true if successful, false if unsuccessful
    public Boolean addItem(String _filename, int _filesize) {
        if (index.containsValue(_filename)) {
            logger.severe("Index already contains " + _filename);
            return false;
        }else {
            IndexItem item = new IndexItem(_filesize);
            index.put(_filename, item);
            return true;
        }
    }

    public Boolean hasItem(String _filename) {
        if (index.containsKey(_filename)) {
            return false;
        }else {
            return true;
        }
    }

    public void removeItem(String _filename){
        logger.info("Removing " + _filename + " from index");

        if (index.get(_filename).getFileState().getCurrentState().equals(FileState.State.remove_complete)) {
            index.remove(_filename);
        } else {
            logger.severe("Can't remove file, not in correct state");
        }

    }

    public IndexItem getItem(String _filename) {
        return index.get(_filename);
    }

    public int getFileSize(String _filename) {
        return index.get(_filename).getFileSize();
    }

    public String list() {
        StringBuilder list = new StringBuilder();
        for (Map.Entry<String, IndexItem> entry : index.entrySet()) {
            if (entry.getValue().getFileState().equals(FileState.State.store_complete)) {
                list.append(entry.getKey()).append(" ");
            }
        }
        return list.toString().trim();
    }

    public List<String> listAsObject() {
        List<String> list = new ArrayList<>();
        for (Map.Entry<String, IndexItem> entry : index.entrySet()) {
            if (entry.getValue().getFileState().equals(FileState.State.store_complete)) {
                list.add(entry.getKey());
            }
        }
        return list;
    }

    public int getTotalFiles() {
        int i = 0;
        for (Map.Entry<String, IndexItem> entry : index.entrySet()) {
            if (entry.getValue().getFileState().equals(FileState.State.store_complete)) {
                i++;
            }
        }
        return i;
    }

    //Unregister
    //Remove the port from all indexItems
    public void unregister(int _port) {
        for (Map.Entry<String, IndexItem> entry : index.entrySet()) {
            if(entry.getValue().getDStores().contains(_port)) {
                entry.getValue().removeDStore(_port);
            }
        }
    }

}