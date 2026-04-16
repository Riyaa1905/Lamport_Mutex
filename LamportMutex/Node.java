import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

public class Node implements Runnable {

    private final int id;
    private final int totalNodes;
    private final Map<Integer, BlockingQueue<Message>> allQueues;

    // Lamport logical clock
    private final AtomicInteger clock = new AtomicInteger(0);

    // Priority queue: order by (timestamp, nodeId) — deterministic tie-breaking
    private final PriorityQueue<Message> requestQueue = new PriorityQueue<>(
        Comparator.comparingInt(Message::getTimestamp)
                  .thenComparingInt(Message::getSenderId)
    );

    // Counts of REPLY messages received for current request
    private final AtomicInteger replyCount = new AtomicInteger(0);

    // Guards requestQueue access
    private final Object queueLock = new Object();

    // How many times this node will enter the critical section
    private final int iterations;

    public Node(int id, int totalNodes, Map<Integer, BlockingQueue<Message>> allQueues, int iterations) {
        this.id = id;
        this.totalNodes = totalNodes;
        this.allQueues = allQueues;
        this.iterations = iterations;
    }

    // ── Lamport clock helpers ──────────────────────────────────────────────

    private int tick() {
        return clock.incrementAndGet();
    }

    private void updateClock(int receivedTs) {
        clock.updateAndGet(current -> Math.max(current, receivedTs) + 1);
    }

    // ── Messaging ──────────────────────────────────────────────────────────

    private void sendToAll(Message.Type type, int timestamp) {
        Message msg = new Message(type, id, timestamp);
        for (int i = 0; i < totalNodes; i++) {
            if (i != id) {
                allQueues.get(i).add(msg);
            }
        }
    }

    private void sendReply(int targetId, int timestamp) {
        allQueues.get(targetId).add(new Message(Message.Type.REPLY, id, timestamp));
    }

    private BlockingQueue<Message> myQueue() {
        return allQueues.get(id);
    }

    // ── Core algorithm ─────────────────────────────────────────────────────

    /** Phase 1 — broadcast REQUEST and wait for (n-1) REPLYs */
    private void requestCS() throws InterruptedException {
        int ts = tick();
        synchronized (queueLock) {
            requestQueue.add(new Message(Message.Type.REQUEST, id, ts));
        }
        System.out.printf("  Node %d → BROADCAST REQUEST  (clock=%d)%n", id, ts);
        sendToAll(Message.Type.REQUEST, ts);

        // Wait until we have replies from every other node AND we are at the
        // head of the request queue (our request has the smallest timestamp).
        while (true) {
            Message msg = myQueue().poll(500, TimeUnit.MILLISECONDS);
            if (msg != null) handleMessage(msg);

            synchronized (queueLock) {
                Message head = requestQueue.peek();
                boolean weAreHead = (head != null && head.getSenderId() == id);
                if (weAreHead && replyCount.get() >= totalNodes - 1) {
                    break;
                }
            }
        }
    }

    /** Execute the critical section */
    private void executeCS(int round) throws InterruptedException {
        System.out.printf("★ Node %d ENTERING critical section  [round %d]%n", id, round);
        Thread.sleep(300 + (int)(Math.random() * 400)); // simulate work
        System.out.printf("★ Node %d EXITING  critical section  [round %d]%n", id, round);
    }

    /** Phase 3 — broadcast RELEASE and reset state */
    private void releaseCS() {
        int ts = tick();
        synchronized (queueLock) {
            requestQueue.removeIf(m -> m.getSenderId() == id);
        }
        replyCount.set(0);
        System.out.printf("  Node %d → BROADCAST RELEASE  (clock=%d)%n", id, ts);
        sendToAll(Message.Type.RELEASE, ts);
    }

    /** Handle an incoming message from the queue */
    private void handleMessage(Message msg) {
        updateClock(msg.getTimestamp());

        switch (msg.getType()) {
            case REQUEST -> {
                synchronized (queueLock) {
                    requestQueue.add(msg);
                }
                System.out.printf("  Node %d ← REQUEST from Node %d  (clock=%d)%n",
                        id, msg.getSenderId(), msg.getTimestamp());
                sendReply(msg.getSenderId(), tick());
            }
            case REPLY -> {
                replyCount.incrementAndGet();
                System.out.printf("  Node %d ← REPLY   from Node %d  (clock=%d)%n",
                        id, msg.getSenderId(), msg.getTimestamp());
            }
            case RELEASE -> {
                synchronized (queueLock) {
                    requestQueue.removeIf(m -> m.getSenderId() == msg.getSenderId());
                }
                System.out.printf("  Node %d ← RELEASE from Node %d  (clock=%d)%n",
                        id, msg.getSenderId(), msg.getTimestamp());
            }
        }
    }

    // ── Thread entry point ─────────────────────────────────────────────────

    @Override
    public void run() {
        try {
            // Small random delay so nodes don't all start simultaneously
            Thread.sleep((long)(Math.random() * 300));

            for (int round = 1; round <= iterations; round++) {
                requestCS();
                executeCS(round);
                releaseCS();

                // Drain any lingering messages (e.g. late REPLYs after RELEASE)
                Message leftover;
                while ((leftover = myQueue().poll()) != null) {
                    handleMessage(leftover);
                }

                Thread.sleep(200 + (int)(Math.random() * 300)); // think time
            }

            System.out.printf("  Node %d finished all rounds.%n", id);

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.printf("Node %d interrupted.%n", id);
        }
    }
}
