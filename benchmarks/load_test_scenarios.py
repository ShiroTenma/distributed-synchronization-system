import asyncio
import time
import json
import random
import aiohttp
import sys
import os

# Set python path to allow imports from root
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.communication.message_passing import MessagePassing

# Configuration
NODES = ["http://localhost:8001", "http://localhost:8002", "http://localhost:8003"]
SECRET_KEY = "default_secret"  # Default secret from Config
mp = MessagePassing(SECRET_KEY)

async def send_encrypted_request(session, node_url, endpoint, payload, role):
    url = f"{node_url}{endpoint}"
    payload_copy = payload.copy()
    payload_copy['role'] = role
    encrypted_data = mp._encrypt(json.dumps(payload_copy))
    
    headers = {
        'Content-Type': 'text/plain',
        'X-Node-Role': role
    }
    
    start_time = time.time()
    try:
        async with session.post(url, data=encrypted_data, headers=headers, timeout=5.0) as resp:
            latency = time.time() - start_time
            if resp.status == 200:
                result = await resp.json()
                return True, latency, result
            else:
                return False, latency, f"HTTP {resp.status}"
    except Exception as e:
        latency = time.time() - start_time
        return False, latency, str(e)

async def benchmark_locks(session, duration=10, concurrency=5):
    print(f"\n--- Starting Lock Manager Benchmark (Duration: {duration}s, Concurrency: {concurrency}) ---")
    start_time = time.time()
    success_count = 0
    failure_count = 0
    latencies = []
    
    async def worker(worker_id):
        nonlocal success_count, failure_count
        client_id = f"benchmark_client_{worker_id}"
        lock_id = f"lock_{worker_id}"
        
        while time.time() - start_time < duration:
            # Randomly select a node to interact with
            node = random.choice(NODES)
            
            # Acquire Lock
            success, latency, res = await send_encrypted_request(
                session, node, "/lock/acquire", 
                {"lock_id": lock_id, "client_id": client_id, "mode": "X"}, 
                "client"
            )
            latencies.append(latency)
            
            if success and res.get("status") == "success":
                success_count += 1
                # Hold the lock briefly
                await asyncio.sleep(0.05)
                # Release Lock
                _, rel_latency, _ = await send_encrypted_request(
                    session, node, "/lock/release", 
                    {"lock_id": lock_id, "client_id": client_id}, 
                    "client"
                )
                latencies.append(rel_latency)
            else:
                failure_count += 1
                await asyncio.sleep(0.1) # backoff on fail
                
    workers = [worker(i) for i in range(concurrency)]
    await asyncio.gather(*workers)
    
    _print_report("Lock Manager", time.time() - start_time, success_count, failure_count, latencies)

async def benchmark_queue(session, duration=10, concurrency=5):
    print(f"\n--- Starting Distributed Queue Benchmark (Duration: {duration}s, Concurrency: {concurrency}) ---")
    start_time = time.time()
    success_count = 0
    failure_count = 0
    latencies = []
    
    async def worker(worker_id):
        nonlocal success_count, failure_count
        topic = f"benchmark_topic_{worker_id}"
        
        while time.time() - start_time < duration:
            node = random.choice(NODES)
            val = random.randint(100, 999)
            
            # Enqueue
            success, latency, res = await send_encrypted_request(
                session, node, "/queue/enqueue", 
                {"topic": topic, "message": {"val": val}}, 
                "client"
            )
            latencies.append(latency)
            
            if success and res.get("status") == "success":
                success_count += 1
            else:
                failure_count += 1
                
            await asyncio.sleep(0.01)
            
            # Dequeue
            success, deq_latency, deq_res = await send_encrypted_request(
                session, node, "/queue/dequeue", 
                {"topic": topic, "client_id": f"worker_{worker_id}"}, 
                "client"
            )
            latencies.append(deq_latency)
            
            if success and deq_res.get("status") == "success":
                success_count += 1
                msg_id = deq_res.get("msg_id")
                # Ack
                _, ack_latency, _ = await send_encrypted_request(
                    session, node, "/queue/ack", 
                    {"msg_id": msg_id}, 
                    "client"
                )
                latencies.append(ack_latency)
            else:
                if not success:
                    failure_count += 1
                    
            await asyncio.sleep(0.05)
            
    workers = [worker(i) for i in range(concurrency)]
    await asyncio.gather(*workers)
    
    _print_report("Queue System", time.time() - start_time, success_count, failure_count, latencies)

async def benchmark_cache(session, duration=10, concurrency=5):
    print(f"\n--- Starting Cache Coherence Benchmark (Duration: {duration}s, Concurrency: {concurrency}) ---")
    start_time = time.time()
    success_count = 0
    failure_count = 0
    latencies = []
    
    async def worker(worker_id):
        nonlocal success_count, failure_count
        key = f"key_{random.randint(1, 10)}"
        
        while time.time() - start_time < duration:
            node = random.choice(NODES)
            
            # 30% Write, 70% Read workload
            if random.random() < 0.3:
                val = f"val_{random.randint(1000, 9999)}"
                success, latency, res = await send_encrypted_request(
                    session, node, "/cache/write", 
                    {"key": key, "value": val}, 
                    "client"
                )
                latencies.append(latency)
                if success and res.get("status") == "success":
                    success_count += 1
                else:
                    failure_count += 1
            else:
                success, latency, res = await send_encrypted_request(
                    session, node, "/cache/read", 
                    {"key": key}, 
                    "client"
                )
                latencies.append(latency)
                if success:
                    success_count += 1
                else:
                    failure_count += 1
                    
            await asyncio.sleep(0.02)
            
    workers = [worker(i) for i in range(concurrency)]
    await asyncio.gather(*workers)
    
    _print_report("Cache System", time.time() - start_time, success_count, failure_count, latencies)

def _print_report(name, elapsed_time, success, failures, latencies):
    total_reqs = len(latencies)
    avg_latency = (sum(latencies) / total_reqs) * 1000 if total_reqs > 0 else 0
    throughput = total_reqs / elapsed_time if elapsed_time > 0 else 0
    
    print(f"Results for {name}:")
    print(f"  - Elapsed Time: {elapsed_time:.2f} seconds")
    print(f"  - Total Requests: {total_reqs}")
    print(f"  - Successful Operations: {success}")
    print(f"  - Failed/Error Operations: {failures}")
    print(f"  - Throughput: {throughput:.2f} req/sec")
    print(f"  - Avg Latency: {avg_latency:.2f} ms")
    if latencies:
        print(f"  - Min Latency: {min(latencies)*1000:.2f} ms")
        print(f"  - Max Latency: {max(latencies)*1000:.2f} ms")

async def main():
    print("Pre-warming check... checking node health...")
    async with aiohttp.ClientSession() as session:
        for node in NODES:
            try:
                async with session.get(f"{node}/health", timeout=2.0) as r:
                    if r.status == 200:
                        data = await r.json()
                        print(f"  Node {data.get('node_id')} is healthy!")
                    else:
                        print(f"  Node at {node} returned HTTP {r.status}")
            except Exception as e:
                print(f"  Failed to connect to node at {node}: {e}")
                print("Make sure you run docker-compose up or start nodes locally on ports 8001, 8002, 8003.")
                sys.exit(1)
        
        # Run benchmarks
        await benchmark_locks(session, duration=5, concurrency=3)
        await benchmark_queue(session, duration=5, concurrency=3)
        await benchmark_cache(session, duration=5, concurrency=3)

if __name__ == "__main__":
    if sys.platform == 'win32':
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    asyncio.run(main())
