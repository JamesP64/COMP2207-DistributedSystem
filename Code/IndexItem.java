public class IndexItem {

    private String fileName;

    //Stored in bytes
    private long fileSize;

    private FileState fileState;

    private DStore[] DStores;

    public IndexItem(String _filename, long _filesize, DStore[] _DStores) {
        this.fileName = _filename;
        this.fileSize = _filesize;
        this.fileState = new FileState();
        this.DStores = _DStores;
    }

    //-----------------------------------------------------------------------
    //Methods

    public void nextState() {
        fileState.nextState();
    }

    //-----------------------------------------------------------------------
    //Getters

    public String getFileName() {
        return fileName;
    }

    public long getFileSize() {
        return fileSize;
    }

    public FileState getFileState() {
        return fileState;
    }

    public DStore[] getDStores() {
        return DStores;
    }

    //-----------------------------------------------------------------------
    //Setters

    public void setFileName(String fileName) {
        this.fileName = fileName;
    }

    public void setFileSize(long fileSize) {
        this.fileSize = fileSize;
    }
}
