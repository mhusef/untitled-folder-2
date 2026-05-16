import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

// Loads a DIMACS 9th Challenge .gr file and returns an adjacency list.
//
// File format:
//   c ...           comment line (skipped)
//   p sp N M        problem line: N nodes, M edges
//   a u v w         directed edge from node u to node v with weight w
//
// DIMACS nodes are 1-indexed; we convert to 0-indexed internally.
public class GraphLoader {

    // Returns adj where adj.get(u) is a list of int[]{neighbor, weight}.
    public static List<List<int[]>> load(String filepath) throws IOException {
        List<List<int[]>> adj = new ArrayList<>();
        int numNodes = 0;
        long edgesRead = 0;

        try (BufferedReader br = new BufferedReader(new FileReader(filepath))) {
            String line;
            while ((line = br.readLine()) != null) {
                if (line.isEmpty()) continue;
                char c = line.charAt(0);

                if (c == 'c') {
                    // comment — skip
                    continue;
                }

                if (c == 'p') {
                    // "p sp N M" — allocate adjacency list
                    String[] parts = line.split("\\s+");
                    numNodes = Integer.parseInt(parts[2]);
                    adj = new ArrayList<>(numNodes);
                    for (int i = 0; i < numNodes; i++) {
                        adj.add(new ArrayList<>());
                    }
                    continue;
                }

                if (c == 'a') {
                    // "a u v w" — directed edge u -> v with weight w
                    String[] parts = line.split("\\s+");
                    int u = Integer.parseInt(parts[1]) - 1;  // 0-indexed
                    int v = Integer.parseInt(parts[2]) - 1;
                    int w = Integer.parseInt(parts[3]);
                    adj.get(u).add(new int[]{v, w});

                    edgesRead++;
                    // progress message every 200k edges
                    if (edgesRead % 200_000 == 0) {
                        System.out.println("  loaded " + edgesRead + " edges ...");
                    }
                }
            }
        }

        System.out.println("  total: " + numNodes + " nodes, " + edgesRead + " edges");
        return adj;
    }
}
