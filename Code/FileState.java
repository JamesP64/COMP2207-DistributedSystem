import java.util.logging.Logger;

public class FileState {

    //Enum of the possible states
    enum State {
        store_in_progress,
        store_complete,
        remove_in_progress,
        remove_complete
    }

    private State currentState;

    private static final Logger logger = Logger.getLogger(FileState.class.getName());

    // Class for the different states a file can be in the index
    // Prevents files from moving through states in the wrong order
    public FileState() {
       this.currentState = State.store_in_progress;
    }

    // Go to the next state - ensures that files move through the states in order
    public void nextState() {
        if (currentState == State.store_in_progress) {
            currentState = State.store_complete;
            logger.info("State changed to store_complete");
        }else if (currentState == State.store_complete) {
            currentState = State.remove_in_progress;
            logger.info("State changed to remove_in_progress");
        }else if (currentState == State.remove_in_progress) {
            currentState = State.remove_complete;
            logger.info("State changed to remove_complete");
        }else {
            logger.severe("Cannot change state after remove_complete");
            throw new Error("Cannot change state, file already removed");
        }
    }

    public State getCurrentState() {
        return currentState;
    }
}