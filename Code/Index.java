import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.logging.Logger;

public class Index {

    private HashMap<String, IndexItem> index;

    //Logger
    private static final Logger logger = Logger.getLogger(Index.class.getName());

    public Index() {
        index = new HashMap<>();
    }

    //Returns true if successful, false if unsuccessful
    public Boolean addItem(String _filename, long _filesize) {
        if (index.containsValue(_filename)) {
            logger.severe("Index already contains " + _filename);
            return false;
        }else {
            IndexItem item = new IndexItem(_filesize);
            index.put(_filename, item);
            return true;
        }
    }

    public IndexItem getItem(String _filename) {
        return index.get(_filename);
    }
}