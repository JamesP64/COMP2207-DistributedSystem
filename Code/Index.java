import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

public class Index {

    private HashMap<String, IndexItem> index;

    public Index() {
        index = new HashMap<>();
    }

    public void addItem(String _filename, long _filesize) {
        IndexItem item = new IndexItem(_filesize);
        index.put(_filename, item);
    }

    public IndexItem getItem(String _filename) {
        return index.get(_filename);
    }
}