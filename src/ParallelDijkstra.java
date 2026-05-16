import java.util.ArrayList;
import java.util.List;
import java.util.PriorityQueue;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RecursiveTask;
import java.util.concurrent.atomic.AtomicLong;

// Parallel Dijkstra using Crauser's OUT criterion.
//
// Reference:
//   Crauser, A., Mehlhorn, K., Meyer, U., & Sanders, P. (1998).
//   "A parallelization of Dijkstra's shortest path algorithm." MFCS 1998.
//   Also: "More Parallelism in Dijkstra's Single-Source Shortest Path
//   Algorithm" (Crauser et al.).
//
// Idea:
//   In each phase, identify every unsettled node that can be SAFELY settled
//   simultaneously — i.e. no future relaxation could lower its distance.
//
//   Let T = min over all unsettled v of (dist[v] + min_outgoing_weight[v]).
//   For any unsettled u with dist[u] <= T, no path through any other
//   unsettled v could reach u with cost less than dist[u], because such a
//   path costs at least dist[v] + min_outgoing_weight(v) >= T >= dist[u].
//
//   Therefore every unsettled u with dist[u] <= T is "safe" — settle them
//   all in parallel and relax their outgoing edges with a ForkJoinPool.
//
// Two PriorityQueues with lazy deletion are used:
//   pqL: ordered by dist[v]       (gives the frontier extraction)
//   pqT: ordered by dist[v] + min_out[v]   (gives the threshold T)
public class ParallelDijkstra {

    public static final long INF = Long.MAX_VALUE / 2;

    // ForkJoinPool work-splitting threshold for parallel edge relaxation
    private static final int FORK_THRESHOLD = 1000;

    public static long[] sssp(List<List<int[]>> adj, int source) {
        int n = adj.size();

        // Precompute the minimum outgoing edge weight per node. If a node has
        // no outgoing edges we use INF so that node never bounds T.
        long[] minOut = new long[n];
        for (int u = 0; u < n; u++) {
            long m = INF;
            for (int[] e : adj.get(u)) {
                if (e[1] < m) m = e[1];
            }
            minOut[u] = m;
        }

        // shared distance array — AtomicLong allows lock-free CAS updates
        AtomicLong[] dist = new AtomicLong[n];
        for (int i = 0; i < n; i++) dist[i] = new AtomicLong(INF);
        dist[source].set(0L);

        boolean[] settled = new boolean[n];

        // Each PQ entry: long[]{key, node, distAtInsertion}.
        // An entry is "stale" if dist[node] != distAtInsertion (lazy deletion).
        PriorityQueue<long[]> pqL = new PriorityQueue<>((a, b) -> Long.compare(a[0], b[0]));
        PriorityQueue<long[]> pqT = new PriorityQueue<>((a, b) -> Long.compare(a[0], b[0]));

        long srcKeyT = (minOut[source] >= INF) ? INF : minOut[source];
        pqL.offer(new long[]{0L, source, 0L});
        pqT.offer(new long[]{srcKeyT, source, 0L});

        ForkJoinPool pool = new ForkJoinPool();
        try {
            while (true) {
                // ---- find threshold T from pqT (skip stale entries) ----
                long T = INF;
                while (!pqT.isEmpty()) {
                    long[] top = pqT.peek();
                    int v = (int) top[1];
                    long distAtIns = top[2];
                    if (settled[v] || dist[v].get() != distAtIns) {
                        pqT.poll();
                        continue;
                    }
                    T = top[0];
                    break;
                }

                // ---- extract frontier: all unsettled u with dist[u] <= T ----
                List<Integer> frontier = new ArrayList<>();
                while (!pqL.isEmpty()) {
                    long[] top = pqL.peek();
                    int u = (int) top[1];
                    long distAtIns = top[2];
                    if (settled[u] || dist[u].get() != distAtIns) {
                        pqL.poll();
                        continue;
                    }
                    if (top[0] > T) break;
                    pqL.poll();
                    settled[u] = true;
                    frontier.add(u);
                }

                if (frontier.isEmpty()) break;   // nothing more reachable

                // ---- relax all frontier nodes' outgoing edges in parallel ----
                int[] front = new int[frontier.size()];
                for (int i = 0; i < front.length; i++) front[i] = frontier.get(i);

                List<long[]> proposals = pool.invoke(
                    new RelaxTask(adj, dist, front, 0, front.length)
                );

                // ---- apply proposals serially (PQ updates are single-threaded) ----
                for (long[] p : proposals) {
                    int v   = (int) p[0];
                    long nd =       p[1];
                    if (settled[v]) continue;

                    long old;
                    boolean improved = false;
                    while (true) {
                        old = dist[v].get();
                        if (nd >= old) break;
                        if (dist[v].compareAndSet(old, nd)) {
                            improved = true;
                            break;
                        }
                    }
                    if (improved) {
                        pqL.offer(new long[]{nd, v, nd});
                        long keyT = (minOut[v] >= INF) ? INF : nd + minOut[v];
                        pqT.offer(new long[]{keyT, v, nd});
                    }
                }
            }
        } finally {
            pool.shutdown();
        }

        long[] result = new long[n];
        for (int i = 0; i < n; i++) result[i] = dist[i].get();
        return result;
    }

    // Parallel edge-relaxation: takes a slice of the frontier and returns a
    // list of (v, newDist) proposals. The main thread applies them.
    private static class RelaxTask extends RecursiveTask<List<long[]>> {
        private final List<List<int[]>> adj;
        private final AtomicLong[] dist;
        private final int[] frontier;
        private final int lo, hi;

        RelaxTask(List<List<int[]>> adj, AtomicLong[] dist,
                  int[] frontier, int lo, int hi) {
            this.adj = adj; this.dist = dist;
            this.frontier = frontier; this.lo = lo; this.hi = hi;
        }

        @Override
        protected List<long[]> compute() {
            int len = hi - lo;
            if (len <= FORK_THRESHOLD) {
                List<long[]> out = new ArrayList<>();
                for (int i = lo; i < hi; i++) {
                    int u = frontier[i];
                    long du = dist[u].get();     // u is settled — final
                    for (int[] e : adj.get(u)) {
                        int v = e[0];
                        int w = e[1];
                        out.add(new long[]{v, du + w});
                    }
                }
                return out;
            }
            int mid = (lo + hi) >>> 1;
            RelaxTask left  = new RelaxTask(adj, dist, frontier, lo, mid);
            RelaxTask right = new RelaxTask(adj, dist, frontier, mid, hi);
            left.fork();
            List<long[]> r = right.compute();
            List<long[]> l = left.join();
            l.addAll(r);
            return l;
        }
    }
}
