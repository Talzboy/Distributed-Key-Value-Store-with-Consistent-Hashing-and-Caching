from __future__ import annotations

import hashlib
import json
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple


class NodeUnavailableError(Exception):
    pass


@dataclass
class CacheEntry:
    value: str
    expiry: float


class LRUCacheTTL:
    """Simple LRU cache with TTL-based expiration."""

    def __init__(self, capacity: int = 128, ttl_seconds: int = 5) -> None:
        self.capacity = capacity
        self.ttl_seconds = ttl_seconds
        self._items: OrderedDict[str, CacheEntry] = OrderedDict()

    def _is_expired(self, entry: CacheEntry) -> bool:
        return time.time() > entry.expiry

    def get(self, key: str) -> Optional[str]:
        if key not in self._items:
            return None

        entry = self._items[key]
        if self._is_expired(entry):
            del self._items[key]
            return None

        self._items.move_to_end(key)
        return entry.value

    def set(self, key: str, value: str) -> None:
        if key in self._items:
            self._items.move_to_end(key)

        self._items[key] = CacheEntry(value=value, expiry=time.time() + self.ttl_seconds)

        if len(self._items) > self.capacity:
            self._items.popitem(last=False)

    def invalidate(self, key: str) -> None:
        self._items.pop(key, None)

    def clear(self) -> None:
        self._items.clear()


class Node:
    def __init__(self, node_id: str) -> None:
        self.node_id = node_id
        self.store: Dict[str, str] = {}
        self.alive = True

    def get(self, key: str) -> Optional[str]:
        if not self.alive:
            raise NodeUnavailableError(f"Node {self.node_id} is unavailable")
        return self.store.get(key)

    def put(self, key: str, value: str) -> None:
        if not self.alive:
            raise NodeUnavailableError(f"Node {self.node_id} is unavailable")
        self.store[key] = value

    def delete(self, key: str) -> None:
        if not self.alive:
            raise NodeUnavailableError(f"Node {self.node_id} is unavailable")
        self.store.pop(key, None)


class ConsistentHashRing:
    def __init__(self, virtual_nodes: int = 50) -> None:
        self.virtual_nodes = virtual_nodes
        self._ring: List[int] = []
        self._hash_to_node: Dict[int, str] = {}
        self._nodes: set[str] = set()

    @staticmethod
    def _hash(value: str) -> int:
        return int(hashlib.sha256(value.encode("utf-8")).hexdigest(), 16)

    def add_node(self, node_id: str) -> None:
        if node_id in self._nodes:
            return

        self._nodes.add(node_id)
        for i in range(self.virtual_nodes):
            point = self._hash(f"{node_id}#{i}")
            self._ring.append(point)
            self._hash_to_node[point] = node_id

        self._ring.sort()

    def remove_node(self, node_id: str) -> None:
        if node_id not in self._nodes:
            return

        self._nodes.remove(node_id)
        to_remove = [p for p, n in self._hash_to_node.items() if n == node_id]
        for point in to_remove:
            self._hash_to_node.pop(point, None)

        self._ring = [p for p in self._ring if p in self._hash_to_node]

    def nodes(self) -> List[str]:
        return sorted(self._nodes)

    def _start_index(self, key: str) -> int:
        if not self._ring:
            raise ValueError("Hash ring has no nodes")

        key_hash = self._hash(key)
        lo, hi = 0, len(self._ring)
        while lo < hi:
            mid = (lo + hi) // 2
            if self._ring[mid] < key_hash:
                lo = mid + 1
            else:
                hi = mid
        return lo % len(self._ring)

    def preference_list(self, key: str, count: int) -> List[str]:
        if not self._ring or count <= 0:
            return []

        unique_nodes = len(self._nodes)
        target = min(count, unique_nodes)
        idx = self._start_index(key)

        seen = set()
        result = []
        for offset in range(len(self._ring)):
            point = self._ring[(idx + offset) % len(self._ring)]
            node_id = self._hash_to_node[point]
            if node_id in seen:
                continue
            seen.add(node_id)
            result.append(node_id)
            if len(result) >= target:
                break

        return result


class DistributedKVStore:
    """Transparent client API on top of a hash-ring + cache + replication."""

    def __init__(self, replication_factor: int = 2, cache_capacity: int = 32, cache_ttl: int = 4) -> None:
        self.ring = ConsistentHashRing(virtual_nodes=100)
        self.nodes: Dict[str, Node] = {}
        self.replication_factor = replication_factor
        self.cache = LRUCacheTTL(capacity=cache_capacity, ttl_seconds=cache_ttl)

    def add_node(self, node_id: str) -> int:
        self.nodes[node_id] = Node(node_id)
        self.ring.add_node(node_id)
        moved = self._rebalance()
        return moved

    def remove_node(self, node_id: str) -> int:
        if node_id not in self.nodes:
            return 0

        # Keep a snapshot of data that still exists on the leaving node.
        departing_data = dict(self.nodes[node_id].store)
        self.ring.remove_node(node_id)
        del self.nodes[node_id]

        moved = self._rebalance(extra_source=departing_data)
        return moved

    def fail_node(self, node_id: str) -> None:
        if node_id in self.nodes:
            self.nodes[node_id].alive = False

    def recover_node(self, node_id: str) -> None:
        if node_id in self.nodes:
            self.nodes[node_id].alive = True

    def _all_known_keys(self, extra_source: Optional[Dict[str, str]] = None) -> Dict[str, str]:
        combined: Dict[str, str] = {}
        for node in self.nodes.values():
            combined.update(node.store)

        if extra_source:
            combined.update(extra_source)

        return combined

    def _rebalance(self, extra_source: Optional[Dict[str, str]] = None) -> int:
        """Re-place keys on their preferred nodes and return move count."""
        all_keys = self._all_known_keys(extra_source=extra_source)
        moved = 0

        # Remove keys from places they should no longer exist.
        for key in list(all_keys.keys()):
            preferred = set(self.ring.preference_list(key, self.replication_factor))
            for node in self.nodes.values():
                if key in node.store and node.node_id not in preferred:
                    del node.store[key]
                    moved += 1

        # Ensure keys exist on preferred nodes.
        for key, value in all_keys.items():
            preferred = self.ring.preference_list(key, self.replication_factor)
            for node_id in preferred:
                node = self.nodes[node_id]
                if node.store.get(key) != value:
                    node.store[key] = value
                    moved += 1

        self.cache.clear()
        return moved

    def put(self, key: str, value: str) -> Dict[str, object]:
        if not self.nodes:
            return {"ok": False, "reason": "No nodes available"}

        targets = self.ring.preference_list(key, self.replication_factor)
        successful_writes = []
        failed_writes = []

        for node_id in targets:
            node = self.nodes[node_id]
            try:
                node.put(key, value)
                successful_writes.append(node_id)
            except NodeUnavailableError:
                failed_writes.append(node_id)

        self.cache.invalidate(key)

        if not successful_writes:
            return {
                "ok": False,
                "reason": "No replica available for write",
                "written_to": successful_writes,
                "failed": failed_writes,
            }

        return {
            "ok": True,
            "written_to": successful_writes,
            "failed": failed_writes,
        }

    def get(self, key: str) -> Dict[str, object]:
        # Users query by key only; node routing is hidden.
        cached = self.cache.get(key)
        if cached is not None:
            return {"ok": True, "value": cached, "source": "cache"}

        if not self.nodes:
            return {"ok": False, "reason": "No nodes available"}

        candidates = self.ring.preference_list(key, max(self.replication_factor, 1))
        down_nodes = []

        for node_id in candidates:
            node = self.nodes[node_id]
            try:
                value = node.get(key)
                if value is not None:
                    self.cache.set(key, value)
                    return {"ok": True, "value": value, "source": f"node:{node_id}"}
            except NodeUnavailableError:
                down_nodes.append(node_id)

        return {
            "ok": False,
            "reason": "Key not found or replicas unavailable",
            "unavailable_nodes": down_nodes,
        }

    def debug_distribution(self) -> Dict[str, List[str]]:
        summary: Dict[str, List[str]] = {}
        for node_id, node in sorted(self.nodes.items()):
            summary[node_id] = sorted(node.store.keys())
        return summary


def pretty_distribution(store: DistributedKVStore) -> None:
    dist = store.debug_distribution()
    print("\nCurrent key distribution per node:")
    for node_id, keys in dist.items():
        state = "UP" if store.nodes[node_id].alive else "DOWN"
        print(f"  - {node_id} [{state}]: {keys}")


def run_demo() -> None:
    print("Distributed KV Simulation: Consistent Hashing + Cache + Failure Handling")
    print("=" * 75)

    # Initial cluster
    kv = DistributedKVStore(replication_factor=2, cache_capacity=4, cache_ttl=3)
    print("\n1) Bootstrapping cluster with 3 nodes...")
    for node_id in ["node-A", "node-B", "node-C"]:
        moved = kv.add_node(node_id)
        print(f"   Added {node_id}; rebalance moved {moved} key placements")

    sample_data = {
        "user:101": {"name": "Alice"},
        "user:102": {"name": "Bob"},
        "user:103": {"name": "Charlie"},
        "user:104": {"name": "Diana"},
        "user:105": {"name": "Eve"},
        "user:106": {"name": "Frank"},
    }

    print("\n2) Writing expected sample data...")
    for key, obj in sample_data.items():
        value = json.dumps(obj)
        result = kv.put(key, value)
        print(f"   PUT {key}: {result}")

    pretty_distribution(kv)

    print("\n3) Demonstrating transparent GET + cache behavior...")
    print("   First read (from node):", kv.get("user:103"))
    print("   Second read (should hit cache):", kv.get("user:103"))
    print("   Waiting for cache TTL to expire...")
    time.sleep(3.2)
    print("   Third read (cache expired, back to node):", kv.get("user:103"))

    print("\n4) Node join: adding node-D and observing limited movement...")
    moved_on_join = kv.add_node("node-D")
    print(f"   Added node-D; rebalance moved {moved_on_join} key placements")
    pretty_distribution(kv)

    print("\n5) Node leave: removing node-B and rebalancing...")
    moved_on_leave = kv.remove_node("node-B")
    print(f"   Removed node-B; rebalance moved {moved_on_leave} key placements")
    pretty_distribution(kv)

    print("\n6) Failure simulation: failing node-A and reading data...")
    kv.fail_node("node-A")
    pretty_distribution(kv)
    print("   GET user:101 with node-A down:", kv.get("user:101"))
    print("   GET user:105 with node-A down:", kv.get("user:105"))

    print("\n7) Recovery simulation: recovering node-A...")
    kv.recover_node("node-A")
    print("   GET user:101 after recovery:", kv.get("user:101"))

    print("\nDemo complete. Client operations stayed key-based only (transparent routing).")


if __name__ == "__main__":
    run_demo()
