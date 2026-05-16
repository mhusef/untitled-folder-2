import java.util.List;
import java.util.PriorityQueue;

// Sequential Dijkstra's algorithm using a binary min-heap (Java PriorityQueue).
//
// Reference:
//   Dijkstra, E.W. (1959). A note on two problems in connexion with graphs.
//   Numerische Mathematik, 1, 269-271.
public class Dijkstra {

    // We use MAX/2 (not MAX) so that "dist + weight" can never overflow.
    public static final long INF = Long.MAX_VALUE / 2;

    // Run Dijkstra from `source` on `adj` (adj.get(u) = list of int[]{v, w}).
    // Returns dist[] where dist[u] is the shortest distance from source to u,
    // or INF if u is unreachable.
    public static long[] sssp(List<List<int[]>> adj, int source) {
        int n = adj.size();
        long[] dist = new long[n];
        for (int i = 0; i < n; i++) dist[i] = INF;
        dist[source] = 0L;

        // priority queue ordered by current tentative distance
        // entry = long[]{distance, node}
        PriorityQueue<long[]> pq = new PriorityQueue<>((a, b) -> Long.compare(a[0], b[0]));
        pq.offer(new long[]{0L, source});

        while (!pq.isEmpty()) {
            long[] top = pq.poll();
            long d = top[0];
            int u = (int) top[1];

            // skip stale entries (lazy deletion)
            if (d > dist[u]) continue;

            // relax outgoing edges
            for (int[] e : adj.get(u)) {
                int v = e[0];
                int w = e[1];
                long nd = d + w;
                if (nd < dist[v]) {
                    dist[v] = nd;
                    pq.offer(new long[]{nd, v});
                }
            }
        }

        return dist;
    }
}
