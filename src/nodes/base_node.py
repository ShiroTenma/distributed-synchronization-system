import asyncio
import os
import json
from aiohttp import web
from src.consensus.raft import Raft
from src.utils.config import Config
from src.communication.message_passing import MessagePassing, RBACMiddleware
from src.nodes.lock_manager import LockManager
from src.nodes.queue_node import QueueNode
from src.nodes.cache_node import CacheNode
from src.utils.metrics import metrics_collector

class BaseNode:
    def __init__(self):
        self.node_id = Config.NODE_ID
        self.port = Config.NODE_PORT
        
        # Ensure peers are full URLs
        self.peers = []
        for peer in Config.PEER_NODES:
            peer = peer.strip()
            if not peer:
                continue
            if not peer.startswith("http"):
                # If it's just host:port, assume http
                peer = f"http://{peer}"
            self.peers.append(peer)
        
        # Ensure storage directory exists
        storage_dir = "storage"
        if not os.path.exists(storage_dir):
            os.makedirs(storage_dir)
            
        # 1. Message Passing and Encryption
        self.mp = MessagePassing(Config.SECRET_KEY)
        
        # 2. Raft Consensus (Updated to pass MessagePassing)
        self.storage_file = os.path.join(storage_dir, f"raft_{self.node_id}.json")
        self.raft = Raft(self.node_id, self.peers, self.storage_file, message_passing=self.mp)
        
        # 3. Lock Manager
        self.lock_manager = LockManager(self.raft)
        
        # 4. Distributed Queue
        self.queue_node = QueueNode(self.node_id, self.port, self.peers, self.mp)
        
        # 5. Distributed Cache (MESI)
        self.cache_node = CacheNode(self.node_id, self.port, self.peers, self.mp)
        
        # Setup Web Application with RBAC Middleware
        self.app = web.Application(middlewares=[RBACMiddleware])
        self.app['message_passing'] = self.mp
        
        self.app.add_routes([
            # Raft routes
            web.post('/raft/request_vote', self.handle_request_vote),
            web.post('/raft/append_entries', self.handle_append_entries),
            web.post('/propose', self.handle_propose),
            
            # Lock Manager routes
            web.post('/lock/acquire', self.handle_lock_acquire),
            web.post('/lock/release', self.handle_lock_release),
            
            # Queue routes
            web.post('/queue/enqueue', self.handle_queue_enqueue),
            web.post('/queue/dequeue', self.handle_queue_dequeue),
            web.post('/queue/ack', self.handle_queue_ack),
            
            # Cache routes
            web.post('/cache/read', self.handle_cache_read),
            web.post('/cache/write', self.handle_cache_write),
            web.post('/cache/read_local', self.handle_cache_read_local),
            web.post('/cache/invalidate', self.handle_cache_invalidate),
            
            # Health check (Skip RBAC via middleware logic)
            web.get('/health', self.handle_health),
            # Metrics endpoint
            web.get('/metrics', self.handle_metrics)
        ])
        self.runner = None

    async def handle_health(self, request):
        return web.json_response({"status": "healthy", "node_id": self.node_id})

    async def handle_metrics(self, request):
        try:
            metrics_data = metrics_collector.get_metrics()
            # Include basic node info
            metrics_data["node_id"] = self.node_id
            metrics_data["raft_state"] = self.raft.state
            metrics_data["active_locks"] = len(self.lock_manager.locks)
            metrics_data["cache_size"] = len(self.cache_node.cache)
            return web.json_response(metrics_data)
        except Exception as e:
            return web.json_response({"error": str(e)}, status=500)

    # --- Raft Handlers (Updated to use MessagePassing) ---
    async def handle_request_vote(self, request):
        try:
            data = await self.mp.receive_message(request)
            term, vote_granted = await self.raft.handle_request_vote(
                data['term'], 
                data['candidate_id'], 
                data['last_log_index'], 
                data['last_log_term']
            )
            return web.json_response({"term": term, "vote_granted": vote_granted})
        except Exception as e:
            return web.json_response({"error": str(e)}, status=400)

    async def handle_append_entries(self, request):
        try:
            data = await self.mp.receive_message(request)
            term, success = await self.raft.handle_append_entries(
                data['term'], 
                data['leader_id'],
                data['prev_log_index'], 
                data['prev_log_term'],
                data['entries'], 
                data['leader_commit']
            )
            return web.json_response({"term": term, "success": success})
        except Exception as e:
            return web.json_response({"error": str(e)}, status=400)

    async def handle_propose(self, request):
        try:
            message = await self.mp.receive_message(request)
            if 'command' not in message:
                return web.json_response({"error": "Missing 'command' in request"}, status=400)
            success = await self.raft.propose(message['command'])
            return web.json_response({"status": "success" if success else "failed"})
        except Exception as e:
            return web.json_response({"error": str(e)}, status=400)

    # --- Lock Manager Handlers ---
    async def handle_lock_acquire(self, request):
        message = await self.mp.receive_message(request)
        lock_id = message.get("lock_id")
        client_id = message.get("client_id")
        mode = message.get("mode", "X")
        success, msg = await self.lock_manager.acquire(lock_id, client_id, mode)
        return web.json_response({"status": "success" if success else "failed", "message": msg})

    async def handle_lock_release(self, request):
        message = await self.mp.receive_message(request)
        lock_id = message.get("lock_id")
        client_id = message.get("client_id")
        success, msg = await self.lock_manager.release(lock_id, client_id)
        return web.json_response({"status": "success" if success else "failed", "message": msg})

    # --- Queue Handlers ---
    async def handle_queue_enqueue(self, request):
        message = await self.mp.receive_message(request)
        topic = message.get("topic")
        msg_content = message.get("message")
        success = await self.queue_node.enqueue(topic, msg_content)
        return web.json_response({"status": "success" if success else "failed"})

    async def handle_queue_dequeue(self, request):
        message = await self.mp.receive_message(request)
        topic = message.get("topic")
        client_id = message.get("client_id")
        result = await self.queue_node.dequeue(topic, client_id)
        if result:
            return web.json_response({"status": "success", **result})
        return web.json_response({"status": "empty"})

    async def handle_queue_ack(self, request):
        message = await self.mp.receive_message(request)
        msg_id = message.get("msg_id")
        success = await self.queue_node.ack(msg_id)
        return web.json_response({"status": "success" if success else "failed"})

    # --- Cache Handlers ---
    async def handle_cache_read(self, request):
        message = await self.mp.receive_message(request)
        key = message.get("key")
        value = await self.cache_node.read(key)
        return web.json_response({"value": value})

    async def handle_cache_write(self, request):
        message = await self.mp.receive_message(request)
        key = message.get("key")
        value = message.get("value")
        await self.cache_node.write(key, value)
        return web.json_response({"status": "success"})

    async def handle_cache_read_local(self, request):
        message = await self.mp.receive_message(request)
        key = message.get("key")
        value = self.cache_node.get_local(key)
        return web.json_response({"value": value})

    async def handle_cache_invalidate(self, request):
        message = await self.mp.receive_message(request)
        key = message.get("key")
        result = self.cache_node.handle_invalidate(key)
        return web.json_response(result)

    async def start(self):
        self.runner = web.AppRunner(self.app)
        await self.runner.setup()
        site = web.TCPSite(self.runner, '0.0.0.0', self.port)
        await site.start()
        print(f"Node {self.node_id} started on port {self.port}")
        await self.raft.run()

    async def stop(self):
        print(f"Stopping node {self.node_id}...")
        await self.raft.stop()
        self.queue_node.stop()
        if self.runner:
            await self.runner.cleanup()

if __name__ == "__main__":
    node = BaseNode()
    loop = asyncio.get_event_loop()
    try:
        loop.run_until_complete(node.start())
        loop.run_forever()
    except KeyboardInterrupt:
        pass
    finally:
        loop.run_until_complete(node.stop())
        loop.close()
