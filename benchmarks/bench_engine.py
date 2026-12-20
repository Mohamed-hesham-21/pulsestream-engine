import json
import time
import tracemalloc
import uuid
import orjson

from src.controllers.comments import CommentController
from src.distributed.consistent_hash import ConsistentHashRing
from src.distributed.quorum_simulator import QuorumCluster
from src.distributed.snowflake import SnowflakeGenerator
from src.models.schemas import CommentCreate


def print_header(title: str) -> None:
    print(f"\n{'=' * 75}")
    print(f" {title}")
    print(f"{'=' * 75}")


def bench_1_snowflake_vs_uuid() -> None:
    print_header("1. ID GENERATION: 64-BIT SNOWFLAKE vs 128-BIT UUIDv4 (500,000 IDs)")
    n = 500_000
    gen = SnowflakeGenerator(node_id=7)

    t0 = time.perf_counter()
    for _ in range(n):
        sid = gen.next_id()
    t1 = time.perf_counter()
    sf_rate = n / (t1 - t0)

    t2 = time.perf_counter()
    for _ in range(n):
        _ = str(uuid.uuid4())
    t3 = time.perf_counter()
    uuid_rate = n / (t3 - t2)

    # Benchmark bitwise decode speed
    t4 = time.perf_counter()
    for _ in range(n):
        _ = SnowflakeGenerator.decode(sid)
    t5 = time.perf_counter()
    decode_rate = n / (t5 - t4)

    print(f"[Snowflake 64-bit]  {sf_rate:>12,.0f} IDs/sec | ({((t1 - t0) / n) * 1e6:.2f} µs/op) [Time-Sortable]")
    print(f"[UUIDv4 128-bit]    {uuid_rate:>12,.0f} IDs/sec | ({((t3 - t2) / n) * 1e6:.2f} µs/op) [Random/Unsorted]")
    print(f"[Snowflake Decode]  {decode_rate:>12,.0f} ops/sec | ({((t5 - t4) / n) * 1e6:.2f} µs/op) [Bitwise Extract]")
    print(f"--> Result: Snowflake is {sf_rate / uuid_rate:.2f}x faster & 50% smaller in memory/index size.")


def bench_2_consistent_hashing() -> None:
    print_header("2. SHARD ROUTING: CONSISTENT HASH RING vs MODULO (hash % N) ON SCALE-OUT")
    nodes_4 = ["shard-1", "shard-2", "shard-3", "shard-4"]
    nodes_5 = ["shard-1", "shard-2", "shard-3", "shard-4", "shard-5"]
    num_keys = 100_000
    keys = [f"post:{i}" for i in range(num_keys)]

    ring = ConsistentHashRing(nodes=nodes_4, virtual_nodes=100)

    # Benchmark routing lookup speed
    t0 = time.perf_counter()
    before_ring = [ring.get_node(k) for k in keys]
    t1 = time.perf_counter()
    lookup_rate = num_keys / (t1 - t0)

    # Add 5th node and check how many keys moved
    ring.add_node("shard-5")
    after_ring = [ring.get_node(k) for k in keys]
    ring_moved = sum(1 for b, a in zip(before_ring, after_ring) if b != a)

    # Compare with naive modulo hashing: hash(k) % N
    before_mod = [nodes_4[hash(k) % 4] for k in keys]
    after_mod = [nodes_5[hash(k) % 5] for k in keys]
    mod_moved = sum(1 for b, a in zip(before_mod, after_mod) if b != a)

    print(f"[Ring Lookup Speed]   {lookup_rate:>12,.0f} routes/sec | ({((t1 - t0) / num_keys) * 1e6:.2f} µs/route)")
    print(f"[Modulo (hash % N)]   {mod_moved:>12,} / {num_keys:,} keys migrated ({mod_moved / num_keys * 100:.1f}% cache/shard miss!)")
    print(f"[Consistent Hashing]  {ring_moved:>12,} / {num_keys:,} keys migrated ({ring_moved / num_keys * 100:.1f}% - Ideal 1/N is 20.0%)")
    print(f"--> Result: Consistent Hashing reduced data migration during scale-out by {mod_moved / max(ring_moved, 1):.1f}x.")


def bench_3_quorum_consensus() -> None:
    print_header("3. CAP THEOREM & QUORUM CONSENSUS: STRONG (CP) vs EVENTUAL (AP)")
    nodes = ["db-node-1", "db-node-2", "db-node-3", "db-node-4", "db-node-5"]
    cluster = QuorumCluster(nodes=nodes, rf=3, node_id=1)
    ops = 50_000

    # Strong Consistency: RF=3, W=2, R=2 (W + R > RF)
    t0 = time.perf_counter()
    for i in range(ops):
        cluster.write(f"k:{i % 1000}", i, w=2)
        _ = cluster.read(f"k:{i % 1000}", r=2)
    t1 = time.perf_counter()
    cp_ops = (ops * 2) / (t1 - t0)

    # Eventual Consistency: RF=3, W=1, R=1 (W + R <= RF)
    t2 = time.perf_counter()
    for i in range(ops):
        cluster.write(f"k:{i % 1000}", i, w=1, simulate_lag=True)
        _ = cluster.read(f"k:{i % 1000}", r=1)
    t3 = time.perf_counter()
    ap_ops = (ops * 2) / (t3 - t2)

    print(f"[Strong CP (W=2, R=2, RF=3)]    {cp_ops:>10,.0f} ops/sec | ({((t1 - t0) / (ops * 2)) * 1e6:.2f} µs/op)")
    print(f"[Eventual AP (W=1, R=1, RF=3)]  {ap_ops:>10,.0f} ops/sec | ({((t3 - t2) / (ops * 2)) * 1e6:.2f} µs/op)")


def bench_4_to_7_controller_scale() -> None:
    print_header("4. INGESTION & MEMORY FOOTPRINT: 1,000,000 RECORDS")
    controller = CommentController(node_id=1)
    total_records = 1_000_000

    tracemalloc.start()
    t0 = time.perf_counter()
    mid_cursor_id: int = 0
    for i in range(total_records):
        # Distribute users across 10,000 unique user_ids to test secondary index selectivity
        payload = CommentCreate(user_id=(i % 10_000) + 1, content="High-scale system design benchmark")
        resp = controller.create_comment(post_id=1, payload=payload)
        if i == total_records // 2:
            mid_cursor_id = resp.comment_id
    t1 = time.perf_counter()
    current_mem, peak_mem = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    write_rps = total_records / (t1 - t0)
    print(f"[Write Throughput]  {total_records:,} comments in {t1 - t0:.2f}s ({write_rps:,.0f} writes/sec)")
    print(f"[Memory Footprint]  {current_mem / (1024 * 1024):.1f} MB total ({current_mem / total_records:.0f} bytes/record)")

    # -------------------------------------------------------------------------
    print_header("5. DEEP PAGINATION AT OFFSET 500,000: O(log N) CURSOR vs O(N) OFFSET SCAN")
    iterations = 5_000
    t0 = time.perf_counter()
    for _ in range(iterations):
        page = controller.get_post_comments(post_id=1, cursor_id=mid_cursor_id, limit=20)
    t1 = time.perf_counter()
    cursor_us = ((t1 - t0) / iterations) * 1e6
    cursor_qps = iterations / (t1 - t0)

    # Naive O(N) Offset Scan simulation (filtering & slicing 500,000 items linearly)
    naive_iters = 50
    t2 = time.perf_counter()
    for _ in range(naive_iters):
        all_post_comments = [
            r for r in controller._store.values()
            if r["post_id"] == 1 and r["parent_comment_id"] is None
        ]
        _ = all_post_comments[500_000 : 500_020]
    t3 = time.perf_counter()
    naive_us = ((t3 - t2) / naive_iters) * 1e6
    naive_qps = naive_iters / (t3 - t2)

    print(f"[O(log N) Bisect Cursor]  {cursor_us:>10.2f} µs/query | ({cursor_qps:>10,.0f} queries/sec)")
    print(f"[O(N) Linear Offset Scan] {naive_us:>10.2f} µs/query | ({naive_qps:>10,.0f} queries/sec)")
    print(f"--> Result: O(log N) Snowflake Cursor Pagination is {naive_us / cursor_us:,.1f}x faster!")

    # -------------------------------------------------------------------------
    print_header("6. SECONDARY INDEX (user_id=42) vs FULL TABLE SCAN ON 1M RECORDS")
    idx_iters = 5_000
    t0 = time.perf_counter()
    for _ in range(idx_iters):
        _ = controller.query_comments(user_id=42, limit=20)
    t1 = time.perf_counter()
    idx_us = ((t1 - t0) / idx_iters) * 1e6

    scan_iters = 20
    t2 = time.perf_counter()
    for _ in range(scan_iters):
        _ = [r for r in controller._store.values() if r["user_id"] == 42][:20]
    t3 = time.perf_counter()
    scan_us = ((t3 - t2) / scan_iters) * 1e6

    print(f"[O(1) Secondary Index]  {idx_us:>10.2f} µs/query | ({idx_iters / (t1 - t0):>10,.0f} queries/sec)")
    print(f"[O(N) Full Table Scan]  {scan_us:>10.2f} µs/query | ({scan_iters / (t3 - t2):>10,.0f} queries/sec)")
    print(f"--> Result: Secondary Index lookup is {scan_us / idx_us:,.1f}x faster!")

    # -------------------------------------------------------------------------
    print_header("7. DELETION AT SCALE: O(1) TOMBSTONE vs O(N) ARRAY SHIFT (list.remove)")
    # Benchmark O(1) Tombstone Delete
    t0 = time.perf_counter()
    controller.delete_comment(mid_cursor_id)
    t1 = time.perf_counter()
    tombstone_us = (t1 - t0) * 1e6

    # Benchmark naive O(N) list.remove() on a 1,000,000-element list
    dummy_list = list(range(total_records))
    t2 = time.perf_counter()
    dummy_list.remove(total_records // 2)
    t3 = time.perf_counter()
    list_remove_us = (t3 - t2) * 1e6

    print(f"[O(1) Tombstone Delete]    {tombstone_us:>10.2f} µs")
    print(f"[O(N) Array list.remove()] {list_remove_us:>10.2f} µs")
    print(f"--> Result: Tombstone soft-deletion is {list_remove_us / max(tombstone_us, 0.01):,.1f}x faster!")

    # -------------------------------------------------------------------------
    print_header("8. JSON SERIALIZATION: RUST ORJSON vs PYTHON STDLIB JSON (20-ITEM PAGE)")
    raw_page = [m.model_dump() for m in page]
    ser_iters = 50_000

    t0 = time.perf_counter()
    for _ in range(ser_iters):
        _ = orjson.dumps(raw_page)
    t1 = time.perf_counter()
    orjson_us = ((t1 - t0) / ser_iters) * 1e6

    t2 = time.perf_counter()
    for _ in range(ser_iters):
        _ = json.dumps(raw_page)
    t3 = time.perf_counter()
    stdlib_us = ((t3 - t2) / ser_iters) * 1e6

    print(f"[Rust orjson.dumps]   {orjson_us:>8.2f} µs/page | ({ser_iters / (t1 - t0):>10,.0f} pages/sec)")
    print(f"[Stdlib json.dumps]   {stdlib_us:>8.2f} µs/page | ({ser_iters / (t3 - t2):>10,.0f} pages/sec)")
    print(f"--> Result: Rust orjson is {stdlib_us / orjson_us:.1f}x faster at serializing API responses!")


if __name__ == "__main__":
    bench_1_snowflake_vs_uuid()
    bench_2_consistent_hashing()
    bench_3_quorum_consensus()
    bench_4_to_7_controller_scale()