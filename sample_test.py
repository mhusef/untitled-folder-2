# quick smoke test — 1 run of each algorithm on CTR
# output is written to both stdout and output/sample_output.txt
import os, sys, time
from main import load_graph, dijkstra, delta_stepping, auto_delta, results_match

FILE = os.path.join(os.path.dirname(__file__), "data", "USA-road-t.NY.gr")
OUT_DIR = os.path.join(os.path.dirname(__file__), "output")
OUT_FILE = os.path.join(OUT_DIR, "sample_output.txt")


# tee writer — print to console AND append to file
class Tee:
    def __init__(self, *streams):
        self.streams = streams
    def write(self, s):
        for st in self.streams:
            if not getattr(st, "closed", False):
                st.write(s); st.flush()
    def flush(self):
        for st in self.streams:
            if not getattr(st, "closed", False):
                st.flush()


if __name__ == "__main__":
    os.makedirs(OUT_DIR, exist_ok=True)
    logf = open(OUT_FILE, "w")
    sys.stdout = Tee(sys.__stdout__, logf)

    print("Loading NY ...", flush=True)
    t0 = time.perf_counter()
    n, adj = load_graph(FILE)
    m = sum(len(nb) for nb in adj)
    print(f"  loaded {n:,} nodes, {m:,} edges in {time.perf_counter()-t0:.1f}s", flush=True)

    delta = auto_delta(adj)
    print(f"  auto delta = {delta:.1f}", flush=True)

    print("Running Dijkstra ...", flush=True)
    t0 = time.perf_counter()
    dist_d = dijkstra(adj, 0)
    t_d = (time.perf_counter() - t0) * 1000
    print(f"  Dijkstra:       {t_d:.0f} ms", flush=True)

    print("Running Delta-Stepping ...", flush=True)
    t0 = time.perf_counter()
    dist_ds = delta_stepping(adj, 0, delta, num_workers=4)
    t_ds = (time.perf_counter() - t0) * 1000
    print(f"  Delta-Stepping: {t_ds:.0f} ms", flush=True)

    print(f"\nResults match:  {results_match(dist_d, dist_ds)}")
    print(f"Speedup:        {t_d / t_ds:.2f}x")

    logf.close()
