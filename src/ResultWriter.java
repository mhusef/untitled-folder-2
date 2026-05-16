import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;

// Writes per-graph benchmark results to a timestamped .txt file under results/.
public class ResultWriter {

    private static final DateTimeFormatter TS_FMT =
        DateTimeFormatter.ofPattern("yyyy-MM-dd_HH-mm-ss");

    // Save results and return the path string (relative to project root).
    public static String save(String name,
                              int nodes, long edges,
                              long[] dijkTimes, long[] dsTimes, long[] pdTimes,
                              int cores, double delta,
                              boolean matchDs, boolean matchPd) throws IOException {
        // create results/ if needed
        Path dir = Paths.get("results");
        Files.createDirectories(dir);

        String timestamp = LocalDateTime.now().format(TS_FMT);
        String filename  = "results_" + name + "_" + timestamp + ".txt";
        Path file = dir.resolve(filename);

        long avgDijk = avg(dijkTimes);
        long avgDs   = avg(dsTimes);
        long avgPd   = avg(pdTimes);
        double speedupDs = (avgDs == 0) ? Double.POSITIVE_INFINITY
                                        : (double) avgDijk / avgDs;
        double speedupPd = (avgPd == 0) ? Double.POSITIVE_INFINITY
                                        : (double) avgDijk / avgPd;

        StringBuilder sb = new StringBuilder();
        sb.append("Graph: ").append(name).append('\n');
        sb.append("Nodes: ").append(nodes).append('\n');
        sb.append("Edges: ").append(edges).append('\n');
        sb.append("Cores used: ").append(cores).append('\n');
        sb.append(String.format("Delta: %.2f%n", delta));
        sb.append('\n');

        sb.append("Dijkstra run times (ms):\n");
        for (int i = 0; i < dijkTimes.length; i++) {
            sb.append("  run ").append(i + 1).append(": ").append(dijkTimes[i]).append('\n');
        }
        sb.append("  average: ").append(avgDijk).append('\n');
        sb.append('\n');

        sb.append("Delta-Stepping run times (ms):\n");
        for (int i = 0; i < dsTimes.length; i++) {
            sb.append("  run ").append(i + 1).append(": ").append(dsTimes[i]).append('\n');
        }
        sb.append("  average: ").append(avgDs).append('\n');
        sb.append('\n');

        sb.append("Parallel Dijkstra (Crauser) run times (ms):\n");
        for (int i = 0; i < pdTimes.length; i++) {
            sb.append("  run ").append(i + 1).append(": ").append(pdTimes[i]).append('\n');
        }
        sb.append("  average: ").append(avgPd).append('\n');
        sb.append('\n');

        sb.append("Summary:\n");
        sb.append(String.format("  Dijkstra avg:           %d ms%n", avgDijk));
        sb.append(String.format("  Delta-Stepping avg:     %d ms  (%.2fx speedup)%n",
                                 avgDs, speedupDs));
        sb.append(String.format("  Parallel Dijkstra avg:  %d ms  (%.2fx speedup)%n",
                                 avgPd, speedupPd));
        sb.append('\n');
        sb.append("Delta-Stepping match:    ").append(matchDs).append('\n');
        sb.append("Parallel Dijkstra match: ").append(matchPd).append('\n');

        Files.writeString(file, sb.toString());
        return file.toString();
    }

    private static long avg(long[] arr) {
        return (long) Arrays.stream(arr).average().orElse(0.0);
    }
}
