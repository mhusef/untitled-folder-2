import java.util.Arrays;
import java.util.List;

// Entry point — loads NY and COL graphs and benchmarks both algorithms.
//
// Usage (from project root):
//   javac -d out src/*.java
//   java -cp out Main
public class Main {

    // path to the DIMACS .gr files (relative to project root)
    private static final String DATA_DIR = "data";

    // (display name, filename) pairs
    private static final String[][] GRAPHS = {
        {"NY",  "USA-road-t.NY.gr"},
        {"COL", "USA-road-t.COL.gr"},
    };

    private static final int RUNS   = 5;
    private static final int SOURCE = 0;

    public static void main(String[] args) throws Exception {
        for (String[] g : GRAPHS) {
            String name     = g[0];
            String filepath = DATA_DIR + "/" + g[1];
            runExperiment(name, filepath);
        }
    }

    private static void runExperiment(String name, String filepath) throws Exception {
        System.out.println("Loading " + name + " from " + filepath + " ...");
        long t0 = System.nanoTime();
        List<List<int[]>> adj;
        try {
            adj = GraphLoader.load(filepath);
        } catch (java.io.FileNotFoundException e) {
            System.out.println("  file not found: " + filepath);
            System.out.println("  download from http://www.diag.uniroma1.it/challenge9/download.shtml\n");
            return;
        }
        long loadMs = (System.nanoTime() - t0) / 1_000_000L;
        int  n = adj.size();
        long m = 0;
        for (List<int[]> nb : adj) m += nb.size();
        System.out.println("  load time: " + loadMs + " ms\n");

        // delta = (average edge weight) / (number of cores)
        long totalW = 0L;
        long edgeCount = 0L;
        for (List<int[]> nb : adj) {
            for (int[] e : nb) {
                totalW += e[1];
                edgeCount++;
            }
        }
        int cores = Runtime.getRuntime().availableProcessors();
        double avgW = (double) totalW / edgeCount;
        double delta = avgW / cores;

        System.out.println("============================================");
        System.out.println("Graph: " + name + " (" + fmt(n) + " nodes | " + fmt(m) + " edges)");
        System.out.println("============================================");

        // -------- Dijkstra: 5 runs --------
        long[] dijkTimes = new long[RUNS];
        long[] distDijk  = null;
        for (int i = 0; i < RUNS; i++) {
            System.out.print("Running Dijkstra (run " + (i + 1) + "/" + RUNS + ") ... ");
            System.out.flush();
            long s0 = System.nanoTime();
            distDijk = Dijkstra.sssp(adj, SOURCE);
            dijkTimes[i] = (System.nanoTime() - s0) / 1_000_000L;
            System.out.println("done in " + dijkTimes[i] + " ms");
        }
        long avgDijk = avg(dijkTimes);
        System.out.println("Dijkstra avg: " + avgDijk + " ms\n");

        // -------- Delta-Stepping: 5 runs --------
        System.out.println("Delta-Stepping: using " + cores + " cores, delta = "
                           + String.format("%.1f", delta));
        long[] dsTimes = new long[RUNS];
        long[] distDs  = null;
        for (int i = 0; i < RUNS; i++) {
            System.out.print("Running Delta-Stepping (run " + (i + 1) + "/" + RUNS + ") ... ");
            System.out.flush();
            long s0 = System.nanoTime();
            distDs = DeltaStepping.sssp(adj, SOURCE, delta);
            dsTimes[i] = (System.nanoTime() - s0) / 1_000_000L;
            System.out.println("done in " + dsTimes[i] + " ms");
        }
        long avgDs = avg(dsTimes);
        System.out.println("Delta-Stepping avg: " + avgDs + " ms\n");

        // -------- Parallel Dijkstra (Crauser): 5 runs --------
        System.out.println("Parallel Dijkstra: using " + cores + " cores (Crauser OUT criterion)");
        long[] pdTimes = new long[RUNS];
        long[] distPd  = null;
        for (int i = 0; i < RUNS; i++) {
            System.out.print("Running Parallel Dijkstra (run " + (i + 1) + "/" + RUNS + ") ... ");
            System.out.flush();
            long s0 = System.nanoTime();
            distPd = ParallelDijkstra.sssp(adj, SOURCE);
            pdTimes[i] = (System.nanoTime() - s0) / 1_000_000L;
            System.out.println("done in " + pdTimes[i] + " ms");
        }
        long avgPd = avg(pdTimes);
        System.out.println("Parallel Dijkstra avg: " + avgPd + " ms\n");

        // -------- Compare + summarise --------
        boolean matchDs = Arrays.equals(distDijk, distDs);
        boolean matchPd = Arrays.equals(distDijk, distPd);
        boolean allMatch = matchDs && matchPd;
        double speedupDs = (avgDs == 0) ? Double.POSITIVE_INFINITY
                                        : (double) avgDijk / avgDs;
        double speedupPd = (avgPd == 0) ? Double.POSITIVE_INFINITY
                                        : (double) avgDijk / avgPd;

        System.out.println("============================================");
        System.out.println("Graph: " + name + " (" + fmt(n) + " nodes | " + fmt(m) + " edges)");
        System.out.println("============================================");
        System.out.print  ("Dijkstra runs:          ");
        for (long t : dijkTimes) System.out.print(t + "ms  ");
        System.out.println();
        System.out.println("Dijkstra avg:           " + avgDijk + " ms");
        System.out.println();
        System.out.print  ("Delta-Stepping runs:    ");
        for (long t : dsTimes) System.out.print(t + "ms  ");
        System.out.println();
        System.out.println("Delta-Stepping avg:     " + avgDs + " ms  ("
                           + String.format("%.2fx speedup", speedupDs) + ")");
        System.out.println();
        System.out.print  ("Parallel Dijkstra runs: ");
        for (long t : pdTimes) System.out.print(t + "ms  ");
        System.out.println();
        System.out.println("Parallel Dijkstra avg:  " + avgPd + " ms  ("
                           + String.format("%.2fx speedup", speedupPd) + ")");
        System.out.println();
        System.out.println("Cores used:             " + cores);
        System.out.println("Delta value:            " + String.format("%.2f", delta));
        System.out.println();
        System.out.println("Delta-Stepping match:   " + matchDs);
        System.out.println("Parallel Dijkstra match:" + matchPd);
        System.out.println("============================================");

        // -------- Save results to file --------
        String path = ResultWriter.save(name, n, m, dijkTimes, dsTimes, pdTimes,
                                        cores, delta, matchDs, matchPd);
        System.out.println("Results saved to: " + path);
        System.out.println();
    }

    private static long avg(long[] arr) {
        long s = 0;
        for (long x : arr) s += x;
        return s / arr.length;
    }

    // pretty-print large numbers with thousands separators
    private static String fmt(long v) { return String.format("%,d", v); }
}
