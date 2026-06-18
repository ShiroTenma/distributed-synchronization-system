import asyncio
import time
from src.consensus.raft import Raft
from src.utils.metrics import metrics_collector

class LockManager:
    def __init__(self, raft_node: Raft):
        self.raft = raft_node
        self.locks = {} # lock_id -> {"exclusive": client_id or None, "shared": set(client_ids)}
        # Integration with Raft: set the callback
        self.raft.commit_callback = self.apply_command

    async def acquire(self, lock_id, client_id, mode, timeout=5.0):
        """
        Acquire a lock in Shared (S) or Exclusive (X) mode.
        Returns (success, message).
        """
        start_time = time.time()
        metrics_collector.increment("lock_acquire_request")
        command = {"op": "LOCK", "id": lock_id, "client": client_id, "mode": mode}
        success = await self.raft.propose(command)
        if not success:
            metrics_collector.record_latency("lock_acquire", time.time() - start_time)
            return False, "Node is not the leader"

        # Wait for the command to be applied to the state machine
        wait_start = time.time()
        while time.time() - wait_start < timeout:
            if self._is_locked(lock_id, client_id, mode):
                metrics_collector.record_latency("lock_acquire", time.time() - start_time)
                metrics_collector.increment("lock_acquire_success")
                return True, "Lock acquired"
            await asyncio.sleep(0.1)
        
        metrics_collector.record_latency("lock_acquire", time.time() - start_time)
        metrics_collector.increment("lock_acquire_timeout")
        return False, f"Lock '{lock_id}' acquisition for client '{client_id}' timed out. Deadlock detected."

    async def release(self, lock_id, client_id):
        """Release a lock held by a client."""
        start_time = time.time()
        metrics_collector.increment("lock_release_request")
        command = {"op": "RELEASE", "id": lock_id, "client": client_id}
        success = await self.raft.propose(command)
        metrics_collector.record_latency("lock_release", time.time() - start_time)
        if not success:
            return False, "Node is not the leader"
        return True, "Release command proposed"

    def _is_locked(self, lock_id, client_id, mode):
        lock = self.locks.get(lock_id)
        if not lock:
            return False
        if mode == 'X':
            return lock["exclusive"] == client_id
        else: # mode == 'S'
            # Client has shared lock if it's in shared set OR if it has exclusive lock
            return client_id in lock["shared"] or lock["exclusive"] == client_id

    async def apply_command(self, command):
        """Applies a committed Raft command to the local lock state."""
        if not isinstance(command, dict):
            return

        op = command.get("op")
        lock_id = command.get("id")
        client_id = command.get("client")
        mode = command.get("mode")

        if op == "LOCK":
            if lock_id not in self.locks:
                self.locks[lock_id] = {"exclusive": None, "shared": set()}
            
            lock = self.locks[lock_id]
            if mode == 'X':
                # Exclusive lock requires no other locks held
                if lock["exclusive"] is None and not lock["shared"]:
                    lock["exclusive"] = client_id
                elif lock["exclusive"] == client_id:
                    pass # Already held
            elif mode == 'S':
                # Shared lock requires no exclusive lock (unless held by self)
                if lock["exclusive"] is None or lock["exclusive"] == client_id:
                    lock["shared"].add(client_id)
        
        elif op == "RELEASE":
            lock = self.locks.get(lock_id)
            if lock:
                if lock["exclusive"] == client_id:
                    lock["exclusive"] = None
                if client_id in lock["shared"]:
                    lock["shared"].remove(client_id)
                
                # Cleanup if no locks left
                if lock["exclusive"] is None and not lock["shared"]:
                    del self.locks[lock_id]
