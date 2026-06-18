import asyncio
import json
import os
import time
from src.utils.hashing import ConsistentHashing
from src.communication.message_passing import MessagePassing
from src.utils.config import Config
from src.utils.metrics import metrics_collector

class QueueNode:
    def __init__(self, node_id, port, peers, message_passing: MessagePassing):
        self.node_id = node_id
        # Use full URL as identifier in the hash ring
        self.self_url = f"http://localhost:{port}"
        self.peers = peers # Already full URLs from Config
        self.all_nodes = [self.self_url] + self.peers
        self.ch = ConsistentHashing(self.all_nodes)
        self.mp = message_passing
        
        # topic -> list of messages
        self.storage = {}
        # msg_id -> {"topic": topic, "message": message, "client_id": client_id, "time": time}
        self.unacked = {}
        
        self.storage_dir = "storage"
        if not os.path.exists(self.storage_dir):
            os.makedirs(self.storage_dir)
        self.storage_file = os.path.join(self.storage_dir, f"queue_{node_id}.json")
        self._load_storage()
        
        self.retry_task = asyncio.create_task(self._retry_unacked())

    def _load_storage(self):
        if os.path.exists(self.storage_file):
            try:
                with open(self.storage_file, 'r') as f:
                    data = json.load(f)
                    self.storage = data.get("storage", {})
                    self.unacked = data.get("unacked", {})
            except Exception as e:
                print(f"Error loading queue storage: {e}")

    def _save_storage(self):
        try:
            with open(self.storage_file, 'w') as f:
                json.dump({"storage": self.storage, "unacked": self.unacked}, f)
        except Exception as e:
            print(f"Error saving queue storage: {e}")

    async def enqueue(self, topic, message):
        """Enqueue a message to the appropriate node based on topic hashing."""
        start_time = time.time()
        metrics_collector.increment("queue_enqueue_request")
        target_node = self.ch.get_node(topic)
        if target_node == self.self_url:
            if topic not in self.storage:
                self.storage[topic] = []
            self.storage[topic].append(message)
            self._save_storage()
            metrics_collector.record_latency("queue_enqueue", time.time() - start_time)
            metrics_collector.increment("queue_enqueue_local")
            return True
        else:
            # Forward to target node
            url = f"{target_node}/queue/enqueue"
            res = await self.mp.send_message(url, {"topic": topic, "message": message}, role="queue")
            metrics_collector.record_latency("queue_enqueue", time.time() - start_time)
            metrics_collector.increment("queue_enqueue_forwarded")
            return res and res.get("status") == "success"

    async def dequeue(self, topic, client_id):
        """Dequeue a message from the appropriate node."""
        start_time = time.time()
        metrics_collector.increment("queue_dequeue_request")
        target_node = self.ch.get_node(topic)
        if target_node == self.self_url:
            if topic in self.storage and self.storage[topic]:
                message = self.storage[topic].pop(0)
                msg_id = f"{topic}_{time.time()}_{abs(hash(json.dumps(message)))}"
                self.unacked[msg_id] = {
                    "topic": topic, 
                    "message": message, 
                    "client_id": client_id, 
                    "time": time.time()
                }
                self._save_storage()
                metrics_collector.record_latency("queue_dequeue", time.time() - start_time)
                metrics_collector.increment("queue_dequeue_local_hit")
                return {"msg_id": msg_id, "message": message}
            metrics_collector.record_latency("queue_dequeue", time.time() - start_time)
            metrics_collector.increment("queue_dequeue_local_empty")
            return None
        else:
            url = f"{target_node}/queue/dequeue"
            res = await self.mp.send_message(url, {"topic": topic, "client_id": client_id}, role="queue")
            metrics_collector.record_latency("queue_dequeue", time.time() - start_time)
            metrics_collector.increment("queue_dequeue_forwarded")
            return res

    async def ack(self, msg_id):
        """Acknowledge a message delivery."""
        start_time = time.time()
        metrics_collector.increment("queue_ack_request")
        if msg_id in self.unacked:
            del self.unacked[msg_id]
            self._save_storage()
            metrics_collector.record_latency("queue_ack", time.time() - start_time)
            metrics_collector.increment("queue_ack_success")
            return True
        metrics_collector.record_latency("queue_ack", time.time() - start_time)
        return False

    async def _retry_unacked(self):
        """Periodically check for unacked messages and return them to the queue if timeout."""
        while True:
            await asyncio.sleep(10)
            now = time.time()
            to_retry = []
            for msg_id, info in list(self.unacked.items()):
                if now - info["time"] > 30: # 30 seconds timeout
                    to_retry.append(msg_id)
            
            for msg_id in to_retry:
                info = self.unacked.pop(msg_id)
                topic = info["topic"]
                if topic not in self.storage:
                    self.storage[topic] = []
                # Return to the front of the queue
                self.storage[topic].insert(0, info["message"])
                print(f"Retrying unacked message: {msg_id}")
            
            if to_retry:
                self._save_storage()
                
    def stop(self):
        if self.retry_task:
            self.retry_task.cancel()
