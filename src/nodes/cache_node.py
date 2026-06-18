import asyncio
import time
from collections import OrderedDict
from src.communication.message_passing import MessagePassing
from src.utils.metrics import metrics_collector

class CacheNode:
    def __init__(self, node_id, port, peers, message_passing: MessagePassing, capacity=100):
        self.node_id = node_id
        self.self_url = f"http://localhost:{port}"
        self.peers = peers
        self.mp = message_passing
        self.capacity = capacity
        # key -> {"value": val, "state": state}
        # States: M (Modified), E (Exclusive), S (Shared), I (Invalid)
        self.cache = OrderedDict()

    async def read(self, key):
        """Read a value from the cache. Implements MESI transitions."""
        start_time = time.time()
        if key in self.cache and self.cache[key]["state"] != "I":
            self.cache.move_to_end(key)
            print(f"Cache hit on node {self.node_id} for key '{key}' (State: {self.cache[key]['state']})")
            metrics_collector.increment("cache_hit")
            metrics_collector.record_latency("cache_read", time.time() - start_time)
            return self.cache[key]["value"]
        
        # Cache miss or Invalid. Fetch from peers.
        print(f"Cache miss/Invalid on node {self.node_id} for key '{key}'. Fetching from peers...")
        metrics_collector.increment("cache_miss")
        value = await self._fetch_from_peers(key)
        if value is not None:
            # Transition to Shared
            self._update_cache(key, value, "S")
            metrics_collector.record_latency("cache_read", time.time() - start_time)
            return value
        
        metrics_collector.record_latency("cache_read", time.time() - start_time)
        return None

    async def write(self, key, value):
        """Write a value to the cache. Transitions to Modified and invalidates peers."""
        start_time = time.time()
        print(f"Write operation on node {self.node_id} for key '{key}'. Invalidating peers...")
        metrics_collector.increment("cache_write")
        # Notify other nodes to transition to 'Invalid' state
        await self._notify_invalidation(key)
        # Local state becomes Modified
        self._update_cache(key, value, "M")
        metrics_collector.record_latency("cache_write", time.time() - start_time)
        return True

    def _update_cache(self, key, value, state):
        """Helper to update cache with LRU eviction."""
        if key in self.cache:
            self.cache.move_to_end(key)
        self.cache[key] = {"value": value, "state": state}
        
        if len(self.cache) > self.capacity:
            # Evict LRU
            evicted_key, _ = self.cache.popitem(last=False)
            print(f"LRU Eviction: Removed key '{evicted_key}' from node {self.node_id}")

    async def _fetch_from_peers(self, key):
        """Try to fetch the value from other nodes."""
        for peer in self.peers:
            url = f"{peer}/cache/read_local"
            try:
                res = await self.mp.send_message(url, {"key": key}, role="cache")
                if res and isinstance(res, dict) and "value" in res and res["value"] is not None:
                    return res["value"]
            except Exception as e:
                print(f"Error fetching from peer {peer}: {e}")
        return None

    async def _notify_invalidation(self, key):
        """Notify all peers to invalidate their copy of the key."""
        tasks = []
        for peer in self.peers:
            url = f"{peer}/cache/invalidate"
            tasks.append(self.mp.send_message(url, {"key": key}, role="cache"))
        
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    def handle_invalidate(self, key):
        """Handle invalidation request from a peer."""
        if key in self.cache:
            self.cache[key]["state"] = "I"
            print(f"Key '{key}' invalidated on node {self.node_id}")
        return {"status": "success"}

    def get_local(self, key):
        """Local read for peer requests. Does not trigger MESI transitions across network."""
        if key in self.cache and self.cache[key]["state"] != "I":
            return self.cache[key]["value"]
        return None
