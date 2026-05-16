import os
import sys
import time
import math
import heapq
import threading
import multiprocessing
from datetime import datetime
from multiprocessing import Pool
from concurrent.futures import ThreadPoolExecutor


# ─── loader ───────────────────────────────────────────────────────────────────

# reads a DIMACS .gr file and returns (num_nodes, adjacency_list)
# nodes are 1-indexed in the file, we shift them to 0-indexed
def load_graph(filepath):
    num_nodes = 0
    adj = []
    with open(filepath, "r") as f:
        for line in f:
            line = line.strip()
            if not line or line[0] == "c":
                continue
            if line[0] == "p":
                parts = line.split()
                num_nodes = int(parts[2])
                adj = [[] for _ in range(num_nodes)]
            elif line[0] == "a":
                parts = line.split()
                u = int(parts[1]) - 1
                v = int(parts[2]) - 1
                w = int(parts[3])
                adj[u].append((v, w))
    return num_nodes, adj


# ─── dijkstra ─────────────────────────────────────────────────────────────────

# classic dijkstra using a binary min-heap
# ref: Dijkstra, E.W. (1959). A note on two problems in connexion with graphs
def dijkstra(adj, source):
    n = len(adj)
    dist = [float("inf")] * n
    dist[source] = 0
    heap = [(0, source)]
    while heap:
        d, u = heapq.heappop(heap)
        if d > dist[u]:
            continue
        for v, w in adj[u]:
            nd = dist[u] + w
            if nd < dist[v]:
                dist[v] = nd
                heapq.heappush(heap, (nd, v))
    return dist


# ─── delta-stepping ───────────────────────────────────────────────────────────

# ref: Meyer, U. & Sanders, P. (2003). Delta-stepping: a parallelizable shortest path algorithm
# ref: Khadka et al. (2023). A Case Study of Adaptive Delta-Stepping in OpenMP

# worker globals — set once per worker via Pool initializer to avoid
# pickling the adjacency list on every bucket iteration
_W_ADJ = None
_W_DELTA = None


def _init_worker(adj, delta):
    global _W_ADJ, _W_DELTA
    _W_ADJ = adj
    _W_DELTA = delta


# parallel light-edge relaxation worker
def _relax_light(args):
    chunk, dist_snap = args
    proposals = []
    for u in chunk:
        d_u = dist_snap[u]
        if d_u == math.inf:
            continue
        for v, w in _W_ADJ[u]:
            if w <= _W_DELTA:
                nd = d_u + w
                proposals.append((v, nd))
    return proposals


# threshold below which we skip multiprocessing and run sequentially
# (IPC overhead dominates for tiny buckets)
_PARALLEL_THRESHOLD = 2000


def _relax_light_seq(chunk, dist_snap, adj, delta):
    proposals = []
    for u in chunk:
        d_u = dist_snap[u]
        if d_u == math.inf:
            continue
        for v, w in adj[u]:
            if w <= delta:
                nd = d_u + w
                proposals.append((v, nd))
    return proposals


def auto_delta(adj):
    total, count = 0, 0
    for nb in adj:
        for _, w in nb:
            total += w
            count += 1
    if not count:
        return 1.0
    return (total / count) / multiprocessing.cpu_count()


def delta_stepping(adj, source, delta, num_workers=4):
    n = len(adj)
    dist = [math.inf] * n
    dist[source] = 0.0

    # buckets[i] holds nodes with tentative dist in [i*delta, (i+1)*delta)
    buckets = {}

    def bucket_idx(d):
        return int(d / delta) if delta > 0 else 0

    def insert(v, d):
        bi = bucket_idx(d)
        if bi not in buckets:
            buckets[bi] = set()
        buckets[bi].add(v)

    def remove(v, d):
        if d == math.inf:
            return
        bi = bucket_idx(d)
        if bi in buckets:
            buckets[bi].discard(v)

    def chunks(lst, k):
        lst = list(lst)
        size = max(1, math.ceil(len(lst) / k))
        for i in range(0, len(lst), size):
            yield lst[i: i + size]

    insert(source, 0.0)

    # init the worker pool once; adj is shipped via initargs so it is
    # pickled exactly num_workers times (not once per bucket)
    pool = Pool(processes=num_workers,
                initializer=_init_worker, initargs=(adj, delta))
    try:
        while True:
            non_empty = [k for k, v in buckets.items() if v]
            if not non_empty:
                break
            current = min(non_empty)
            deleted = set()

            # phase 1: drain bucket with light edges
            while buckets.get(current):
                R = list(buckets[current])
                deleted.update(R)
                buckets[current] = set()

                snap = dist                       # read-only snapshot reference
                if len(R) >= _PARALLEL_THRESHOLD:
                    work = [(ch, snap) for ch in chunks(R, num_workers)]
                    results = pool.map(_relax_light, work)
                else:
                    # too few nodes — sequential is faster than IPC
                    results = [_relax_light_seq(R, snap, adj, delta)]

                for proposals in results:
                    for v, nd in proposals:
                        if nd < dist[v]:
                            remove(v, dist[v])
                            dist[v] = nd
                            insert(v, nd)

            # phase 2: relax heavy edges sequentially after bucket drains
            for u in deleted:
                d_u = dist[u]
                if d_u == math.inf:
                    continue
                for v, w in adj[u]:
                    if w > delta:
                        nd = d_u + w
                        if nd < dist[v]:
                            remove(v, dist[v])
                            dist[v] = nd
                            insert(v, nd)

            buckets.pop(current, None)
    finally:
        pool.close()
        pool.join()

    return dist


# ─── parallel dijkstra (Crauser) ──────────────────────────────────────────────

# ref: Crauser, A., Mehlhorn, K., Meyer, U., & Sanders, P. (1998).
#      "A parallelization of Dijkstra's shortest path algorithm." MFCS.
#      Also: "More Parallelism in Dijkstra's Single-Source Shortest Path
#      Algorithm" (Crauser et al.).
#
# Each phase computes:
#   L = min dist among unsettled
#   T = min over unsettled v of (dist[v] + min_outgoing_weight[v])  -- OUT criterion
# Then every unsettled u with dist[u] <= T can be safely settled in parallel,
# because any future path through some other unsettled v has cost >= T.
#
# Parallelism uses ThreadPoolExecutor — threads share memory, so no pickling
# overhead.  Two heaps (with lazy deletion) keep L and T cheap to query.
def parallel_dijkstra(adj, source, num_workers=None):
    if num_workers is None:
        num_workers = multiprocessing.cpu_count()

    n = len(adj)
    INF = math.inf

    # precompute min outgoing edge weight per node
    min_out = [INF] * n
    for u in range(n):
        m = INF
        for _, w in adj[u]:
            if w < m:
                m = w
        min_out[u] = m

    dist = [INF] * n
    dist[source] = 0
    settled = [False] * n

    # heap entries are (key, node, dist_at_insertion);
    # entry is stale if settled[node] or dist[node] != dist_at_insertion
    heap_L = [(0, source, 0)]
    src_key_T = min_out[source] if min_out[source] != INF else INF
    heap_T = [(src_key_T, source, 0)]

    # workers receive a slice of the frontier and return a list of
    # (v, new_dist) proposals. dist[] and adj are read-only here so it is
    # safe to share across threads.
    def relax_slice(slice_nodes):
        proposals = []
        for u in slice_nodes:
            d_u = dist[u]
            for v, w in adj[u]:
                proposals.append((v, d_u + w))
        return proposals

    def chunks(lst, k):
        size = max(1, math.ceil(len(lst) / k))
        for i in range(0, len(lst), size):
            yield lst[i: i + size]

    with ThreadPoolExecutor(max_workers=num_workers) as pool:
        while True:
            # ---- find threshold T from heap_T (skip stale) ----
            T = INF
            while heap_T:
                key, v, dai = heap_T[0]
                if settled[v] or dist[v] != dai:
                    heapq.heappop(heap_T)
                    continue
                T = key
                break

            # ---- extract frontier: all unsettled u with dist[u] <= T ----
            frontier = []
            while heap_L:
                key, u, dai = heap_L[0]
                if settled[u] or dist[u] != dai:
                    heapq.heappop(heap_L)
                    continue
                if key > T:
                    break
                heapq.heappop(heap_L)
                settled[u] = True
                frontier.append(u)

            if not frontier:
                break

            # ---- parallel edge relaxation ----
            if len(frontier) >= _PARALLEL_THRESHOLD:
                slices = list(chunks(frontier, num_workers))
                results = list(pool.map(relax_slice, slices))
            else:
                results = [relax_slice(frontier)]

            # ---- apply proposals (single-threaded; updates heaps + dist) ----
            for proposals in results:
                for v, nd in proposals:
                    if settled[v]:
                        continue
                    if nd < dist[v]:
                        dist[v] = nd
                        heapq.heappush(heap_L, (nd, v, nd))
                        mo = min_out[v]
                        key_T = INF if mo == INF else nd + mo
                        heapq.heappush(heap_T, (key_T, v, nd))

    return dist


# ─── experiment runner ────────────────────────────────────────────────────────

DATA_DIR   = os.path.join(os.path.dirname(__file__), "data")
OUTPUT_DIR = os.path.join(os.path.dirname(__file__), "output")

GRAPHS = [
    ("NY",  "USA-road-t.NY.gr"),
    ("COL", "USA-road-t.COL.gr"),
]

RUNS    = 5
SOURCE  = 0
WORKERS = multiprocessing.cpu_count()


def results_match(d1, d2):
    if len(d1) != len(d2):
        return False
    for a, b in zip(d1, d2):
        if math.isinf(a) and math.isinf(b):
            continue
        if abs(a - b) > 1e-6:
            return False
    return True


# live elapsed-time ticker — runs a daemon thread that overwrites the
# console line every 0.5s until stop() is called
class LiveTimer:
    def __init__(self, label):
        self.label = label
        self._stop = threading.Event()
        self._t0 = None
        self._thread = None

    def __enter__(self):
        self._t0 = time.perf_counter()
        self._thread = threading.Thread(target=self._tick, daemon=True)
        self._thread.start()
        return self

    def _tick(self):
        while not self._stop.is_set():
            elapsed = time.perf_counter() - self._t0
            sys.stdout.write(f"\r{self.label}  [elapsed: {elapsed:.1f}s]")
            sys.stdout.flush()
            self._stop.wait(0.5)

    def __exit__(self, *args):
        self._stop.set()
        self._thread.join()
        elapsed = time.perf_counter() - self._t0
        # final line — overwrite ticker then newline
        sys.stdout.write(f"\r{self.label}  [elapsed: {elapsed:.1f}s]\n")
        sys.stdout.flush()
        self.elapsed_ms = elapsed * 1000


def save_results(name, n, m, dijk_times, delta_times, pd_times,
                 delta, workers, match_ds, match_pd, timestamp):
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    fname = f"results_{name}_{timestamp}.txt"
    path = os.path.join(OUTPUT_DIR, fname)

    avg_dijk  = sum(dijk_times)  / len(dijk_times)
    avg_delta = sum(delta_times) / len(delta_times)
    avg_pd    = sum(pd_times)    / len(pd_times)
    speedup_ds = avg_dijk / avg_delta if avg_delta > 0 else float("inf")
    speedup_pd = avg_dijk / avg_pd    if avg_pd    > 0 else float("inf")

    with open(path, "w") as f:
        f.write(f"Graph: {name}\n")
        f.write(f"Nodes: {n:,}\n")
        f.write(f"Edges: {m:,}\n")
        f.write(f"Delta: {delta:.2f}\n")
        f.write(f"Cores used: {workers}\n")
        f.write(f"Source node: {SOURCE}\n")
        f.write("\n")
        f.write("Dijkstra run times (ms):\n")
        for i, t in enumerate(dijk_times, 1):
            f.write(f"  run {i}: {t:.2f}\n")
        f.write(f"  average: {avg_dijk:.2f}\n")
        f.write("\n")
        f.write("Delta-Stepping run times (ms):\n")
        for i, t in enumerate(delta_times, 1):
            f.write(f"  run {i}: {t:.2f}\n")
        f.write(f"  average: {avg_delta:.2f}\n")
        f.write("\n")
        f.write("Parallel Dijkstra (Crauser) run times (ms):\n")
        for i, t in enumerate(pd_times, 1):
            f.write(f"  run {i}: {t:.2f}\n")
        f.write(f"  average: {avg_pd:.2f}\n")
        f.write("\n")
        f.write("Summary:\n")
        f.write(f"  Dijkstra avg:          {avg_dijk:.0f} ms\n")
        f.write(f"  Delta-Stepping avg:    {avg_delta:.0f} ms  ({speedup_ds:.2f}x speedup)\n")
        f.write(f"  Parallel Dijkstra avg: {avg_pd:.0f} ms  ({speedup_pd:.2f}x speedup)\n")
        f.write("\n")
        f.write(f"Delta-Stepping match:    {match_ds}\n")
        f.write(f"Parallel Dijkstra match: {match_pd}\n")

    return fname


def run_experiment(name, filepath):
    if not os.path.exists(filepath):
        print(f"file not found: {filepath}")
        print(f"  download from http://www.diag.uniroma1.it/challenge9/download.shtml\n")
        return

    # load graph (no timer — usually <1s for NY/COL)
    print(f"Loading {name} ...", flush=True)
    n, adj = load_graph(filepath)
    m = sum(len(nb) for nb in adj)
    delta = auto_delta(adj)

    print("=" * 60)
    print(f"Graph: {name} ({n:,} nodes | {m:,} edges)")
    print("=" * 60)

    # --- Dijkstra: 5 runs ---
    dijk_times = []
    dist_dijk  = None
    for i in range(RUNS):
        with LiveTimer(f"Running Dijkstra (run {i+1}/{RUNS}) ...") as t:
            dist_dijk = dijkstra(adj, SOURCE)
        dijk_times.append(t.elapsed_ms)
    avg_dijk = sum(dijk_times) / RUNS
    print(f"Dijkstra avg: {avg_dijk:.0f} ms\n")

    # --- Delta-Stepping: 5 runs ---
    print(f"Delta-Stepping: using {WORKERS} cores, delta = {delta:.1f}")
    delta_times = []
    dist_delta  = None
    for i in range(RUNS):
        with LiveTimer(f"Running Delta-Stepping (run {i+1}/{RUNS}) ...") as t:
            dist_delta = delta_stepping(adj, SOURCE, delta, num_workers=WORKERS)
        delta_times.append(t.elapsed_ms)
    avg_delta = sum(delta_times) / RUNS
    print(f"Delta-Stepping avg: {avg_delta:.0f} ms\n")

    # --- Parallel Dijkstra (Crauser, ThreadPoolExecutor): 5 runs ---
    print(f"Parallel Dijkstra: using {WORKERS} threads (Crauser OUT criterion)")
    pd_times = []
    dist_pd  = None
    for i in range(RUNS):
        with LiveTimer(f"Running Parallel Dijkstra (run {i+1}/{RUNS}) ...") as t:
            dist_pd = parallel_dijkstra(adj, SOURCE, num_workers=WORKERS)
        pd_times.append(t.elapsed_ms)
    avg_pd = sum(pd_times) / RUNS
    print(f"Parallel Dijkstra avg: {avg_pd:.0f} ms\n")

    # --- Compare + save ---
    speedup_ds = avg_dijk / avg_delta if avg_delta > 0 else float("inf")
    speedup_pd = avg_dijk / avg_pd    if avg_pd    > 0 else float("inf")
    match_ds = results_match(dist_dijk, dist_delta)
    match_pd = results_match(dist_dijk, dist_pd)
    timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    fname = save_results(name, n, m, dijk_times, delta_times, pd_times,
                         delta, WORKERS, match_ds, match_pd, timestamp)

    print(f"Dijkstra avg:          {avg_dijk:.0f} ms")
    print(f"Delta-Stepping avg:    {avg_delta:.0f} ms  ({speedup_ds:.2f}x speedup)")
    print(f"Parallel Dijkstra avg: {avg_pd:.0f} ms  ({speedup_pd:.2f}x speedup)")
    print(f"Delta-Stepping match:    {match_ds}")
    print(f"Parallel Dijkstra match: {match_pd}")
    print(f"Results saved to: {fname}")
    print("=" * 60 + "\n")


if __name__ == "__main__":
    for name, filename in GRAPHS:
        run_experiment(name, os.path.join(DATA_DIR, filename))
