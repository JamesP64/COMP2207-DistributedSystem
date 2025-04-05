public class FileState {
    enum State {
        store_in_progress,
        store_complete,
        remove_in_progress,
        remove_complete
    }

    private State currentState;

    public FileState() {
       this.currentState = State.store_in_progress;
    }

    public void nextState() {
        if (currentState == State.store_in_progress) {
            currentState = State.store_complete;
        }else if (currentState == State.store_complete) {
            currentState = State.remove_in_progress;
        }else if (currentState == State.remove_in_progress) {
            currentState = State.remove_complete;
        }else {
            throw new Error("Cannot change state, file already removed");
        }
    }

    public State getCurrentState() {
        return currentState;
    }
}