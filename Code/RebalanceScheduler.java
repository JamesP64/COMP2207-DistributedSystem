import java.net.Socket;
import java.util.Queue;
import java.util.concurrent.*;

public class RebalanceScheduler {
    private final ScheduledExecutorService scheduler;
    private final Controller controller;
    private final long period;

    public RebalanceScheduler(Controller controller, long rebalancePeriod) {
        this.controller = controller;
        this.period = rebalancePeriod;
        this.scheduler = Executors.newScheduledThreadPool(1);
    }

    public void start() {
        scheduler.scheduleAtFixedRate(() -> {
            try {
                if (!controller.isRebalancing() && controller.hasEnoughDstores()) {
                    controller.safeRebalance();
                }
            } catch (Exception e) {
                System.err.println("Exception during rebalance: " + e.getMessage());
            }
        }, period, period, TimeUnit.MILLISECONDS);
    }


    public void stop() {
        scheduler.shutdownNow();
    }
}
