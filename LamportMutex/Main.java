import java.util.*;
import java.util.concurrent.*;

/**
 * Lamport's Distributed Mutual Exclusion Algorithm
 * ─────────────────────────────────────────────────
 * Simulates N nodes on a single machine using threads.
 * Each node's "network channel" is a BlockingQueue<Message>.
 *
 * Algorithm summary:
 *   1. REQUEST  – Node broadcasts (REQUEST, ts, id) to all peers and
 *                 enqueues its own request locally.
 *   2. REPLY    – On receiving REQUEST, a node replies immediately
 *                 (unless it also wants CS and has priority).
 *   3. CS entry – Allowed when: (a) our REQUEST is at the head of the
 *                 local priority queue AND (b) we have REPLYs from all
 *                 other nodes.
 *   4. RELEASE  – After leaving CS, broadcast RELEASE so peers can
 *                 remove our REQUEST from their queues.
 *
 * Ordering: requests are ordered by (timestamp, nodeId) to break ties
 * deterministically, guaranteeing mutual exclusion and fairness (FIFO).
 */
public class Main {

    public static void main(String[] args) throws InterruptedException {

        final int TOTAL_NODES  = 4;   // number of simulated nodes
        final int ITERATIONS   = 2;   // CS entries per node

        System.out.println("╔══════════════════════════════════════════════════╗");
        System.out.println("║   Lamport's Mutual Exclusion — Java Simulation   ║");
        System.out.printf ("║   Nodes: %-3d   Iterations per node: %-3d         ║%n",
                TOTAL_NODES, ITERATIONS);
        System.out.println("╚══════════════════════════════════════════════════╝");
        System.out.println();

        // One unbounded queue per node acts as the message channel
        Map<Integer, BlockingQueue<Message>> queues = new HashMap<>();
        for (int i = 0; i < TOTAL_NODES; i++) {
            queues.put(i, new LinkedBlockingQueue<>());
        }

        // Create and start node threads
        Thread[] threads = new Thread[TOTAL_NODES];
        for (int i = 0; i < TOTAL_NODES; i++) {
            Node node = new Node(i, TOTAL_NODES, queues, ITERATIONS);
            threads[i] = new Thread(node, "Node-" + i);
        }

        long startTime = System.currentTimeMillis();
        for (Thread t : threads) t.start();
        for (Thread t : threads) t.join();
        long elapsed = System.currentTimeMillis() - startTime;

        System.out.println();
        System.out.println("══════════════════════════════════════════════════");
        System.out.printf ("  Simulation complete in %d ms%n", elapsed);
        System.out.printf ("  All %d nodes completed %d CS entries each ✓%n",
                TOTAL_NODES, ITERATIONS);
        System.out.println("══════════════════════════════════════════════════");
    }
}
