import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RecursiveTask;
import java.util.concurrent.atomic.AtomicLong;

// Parallel Delta-Stepping single-source shortest path algorithm.
//
// References:
//   Meyer, U. & Sanders, P. (2003). Delta-stepping: a parallelizable shortest
//   path algorithm. Journal of Algorithms, 49(1), 114-152.
//
//   Khadka et al. (2023). A Case Study of Adaptive Delta-Stepping in OpenMP.
//   IEEE IPDPSW.
//
// Idea:
//   * partition nodes into buckets of width delta (bucket i = distances in
//     [i*delta, (i+1)*delta))
//   * process the smallest non-empty bucket; relax "light" edges (w <= delta)
//     in parallel via ForkJoinPool until the bucket stops growing
//   * then relax "heavy" edges (w > delta) sequentially from every node that
//     was ever in this bucket
//   * move to the next non-empty bucket
//
// Distances are stored in AtomicLong[] so the relaxation can be thread-safe.
public class DeltaStepping {

    public static final long INF = Long.MAX_VALUE / 2;

    // Threshold below which the ForkJoinPool stops splitting and processes
    // the chunk sequentially. Avoids creating tasks for tiny work units.
    private static final int FORK_THRESHOLD = 1000;

    // Run delta-stepping from `source`. Returns dist[] in the same format
    // as Dijkstra so the two can be compared with Arrays.equals.
    public static long[] sssp(List<List<int[]>> adj, int source, double delta) {
        int n = adj.size();

        // shared atomic distance array (allows lock-free updates from threads)
        AtomicLong[] dist = new AtomicLong[n];
        for (int i = 0; i < n; i++) dist[i] = new AtomicLong(INF);
        dist[source].set(0L);

        // buckets: bucketIndex -> set of node ids in that bucket
        // bucket management is done on the main thread, so a plain HashMap is fine
        Map<Integer, Set<Integer>> buckets = new HashMap<>();
        insertBucket(buckets, source, 0L, delta);

        ForkJoinPool pool = new ForkJoinPool();
        try {
            while (!buckets.isEmpty()) {
                int current = minBucket(buckets);
                Set<Integer> bucket = buckets.get(current);
                if (bucket == null || bucket.isEmpty()) {
                    buckets.remove(current);
                    continue;
                }

                // remember everything that entered this bucket — needed for
                // the heavy-edge phase later
                Set<Integer> seen = new HashSet<>();

                // -------- Phase 1: drain the bucket with LIGHT edges --------
                while (true) {
                    Set<Integer> R = buckets.get(current);
                    if (R == null || R.isEmpty()) break;

                    // snapshot the current contents, then clear the bucket
                    // so freshly-relaxed nodes can re-enter it cleanly
                    int[] nodes = new int[R.size()];
                    int idx = 0;
                    for (int v : R) nodes[idx++] = v;
                    seen.addAll(R);
                    R.clear();

                    // run light-edge relaxation in parallel — collects proposals
                    List<long[]> proposals = pool.invoke(
                        new LightRelaxTask(adj, dist, nodes, 0, nodes.length, delta)
                    );

                    // apply proposals on the main thread (single-writer to buckets)
                    for (long[] p : proposals) {
                        int v = (int) p[0];
                        long nd = p[1];
                        tryRelax(v, nd, dist, buckets, delta);
                    }
                }

                // -------- Phase 2: HEAVY edges (sequential) --------
                for (int u : seen) {
                    long du = dist[u].get();
                    if (du >= INF) continue;
                    for (int[] e : adj.get(u)) {
                        int v = e[0];
                        int w = e[1];
                        if (w > delta) {
                            tryRelax(v, du + w, dist, buckets, delta);
                        }
                    }
                }

                // current bucket fully processed
                buckets.remove(current);
            }
        } finally {
            pool.shutdown();
        }

        // unpack AtomicLong[] -> long[] for the caller
        long[] result = new long[n];
        for (int i = 0; i < n; i++) result[i] = dist[i].get();
        return result;
    }

    // Attempt to lower dist[v] to newDist, and if it succeeds, move v to the
    // correct bucket. Called only from the main thread, so bucket access is
    // safe without synchronization.
    private static void tryRelax(int v, long newDist, AtomicLong[] dist,
                                 Map<Integer, Set<Integer>> buckets, double delta) {
        // CAS loop so even sequential calls compose with the atomic field
        long old;
        do {
            old = dist[v].get();
            if (newDist >= old) return;     // no improvement
        } while (!dist[v].compareAndSet(old, newDist));

        // remove v from its old bucket (if it had one)
        if (old < INF) {
            int ob = bucketIndex(old, delta);
            Set<Integer> oldSet = buckets.get(ob);
            if (oldSet != null) oldSet.remove(v);
        }
        // add v to its new bucket
        insertBucket(buckets, v, newDist, delta);
    }

    private static int bucketIndex(long d, double delta) {
        return (int) Math.floor(d / delta);
    }

    private static void insertBucket(Map<Integer, Set<Integer>> buckets,
                                     int v, long d, double delta) {
        int b = bucketIndex(d, delta);
        buckets.computeIfAbsent(b, k -> new HashSet<>()).add(v);
    }

    private static int minBucket(Map<Integer, Set<Integer>> buckets) {
        int min = Integer.MAX_VALUE;
        for (int k : buckets.keySet()) if (k < min) min = k;
        return min;
    }

    // ---------------------------------------------------------------------
    // Parallel light-edge relaxation. Splits the input node range in halves
    // until each leaf has <= FORK_THRESHOLD nodes, then collects proposals.
    // Proposals are applied by the main thread (single-writer to buckets).
    // ---------------------------------------------------------------------
    private static class LightRelaxTask extends RecursiveTask<List<long[]>> {
        private final List<List<int[]>> adj;
        private final AtomicLong[] dist;
        private final int[] nodes;
        private final int lo, hi;
        private final double delta;

        LightRelaxTask(List<List<int[]>> adj, AtomicLong[] dist,
                       int[] nodes, int lo, int hi, double delta) {
            this.adj   = adj;
            this.dist  = dist;
            this.nodes = nodes;
            this.lo    = lo;
            this.hi    = hi;
            this.delta = delta;
        }

        @Override
        protected List<long[]> compute() {
            int len = hi - lo;
            if (len <= FORK_THRESHOLD) {
                // leaf — scan light edges in this slice, build proposal list
                List<long[]> out = new ArrayList<>();
                for (int i = lo; i < hi; i++) {
                    int u = nodes[i];
                    long du = dist[u].get();
                    if (du >= INF) continue;
                    for (int[] e : adj.get(u)) {
                        int v = e[0];
                        int w = e[1];
                        if (w <= delta) {
                            out.add(new long[]{v, du + w});
                        }
                    }
                }
                return out;
            }
            // internal node — split in half and fork
            int mid = (lo + hi) >>> 1;
            LightRelaxTask left  = new LightRelaxTask(adj, dist, nodes, lo, mid, delta);
            LightRelaxTask right = new LightRelaxTask(adj, dist, nodes, mid, hi, delta);
            left.fork();
            List<long[]> r = right.compute();
            List<long[]> l = left.join();
            l.addAll(r);
            return l;
        }
    }
}
