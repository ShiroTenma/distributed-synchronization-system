import asyncio
import random
import time
import json
import os
import aiohttp
from typing import List, Dict, Optional

class RaftState:
    FOLLOWER = "Follower"
    CANDIDATE = "Candidate"
    LEADER = "Leader"

class Raft:
    def __init__(self, node_id: str, peers: List[str], storage_file: str, message_passing=None, commit_callback=None):
        self.node_id = node_id
        self.peers = [peer.strip() for peer in peers if peer.strip()]
        self.storage_file = storage_file
        self.mp = message_passing
        self.commit_callback = commit_callback
        
        # Persistent state on all servers
        self.current_term = 0
        self.voted_for = None
        self.log = [] # Entries: {"term": int, "command": any}
        
        # Volatile state on all servers
        self.commit_index = -1
        self.last_applied = -1
        
        # Volatile state on leaders
        self.next_index = {}
        self.match_index = {}
        
        self.state = RaftState.FOLLOWER
        self.election_timeout = self._get_new_election_timeout()
        self.last_heartbeat_received = time.time()
        
        self._load_state()
        
        self.lock = asyncio.Lock()
        self.election_task = None
        self.heartbeat_task = None
        self.is_running = False

    def _get_new_election_timeout(self) -> float:
        return random.uniform(2.0, 4.0)

    def _save_state(self):
        state = {
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "log": self.log
        }
        with open(self.storage_file, 'w') as f:
            json.dump(state, f)

    def _load_state(self):
        if os.path.exists(self.storage_file):
            try:
                with open(self.storage_file, 'r') as f:
                    state = json.load(f)
                    self.current_term = state.get("current_term", 0)
                    self.voted_for = state.get("voted_for")
                    self.log = state.get("log", [])
            except (json.JSONDecodeError, IOError):
                pass

    async def run(self):
        self.is_running = True
        self.election_task = asyncio.create_task(self._election_timer())
        self.apply_task = asyncio.create_task(self._apply_entries())
        print(f"Raft node {self.node_id} is running as {self.state}")

    async def stop(self):
        self.is_running = False
        if self.election_task:
            self.election_task.cancel()
        if self.heartbeat_task:
            self.heartbeat_task.cancel()
        if self.apply_task:
            self.apply_task.cancel()

    async def _apply_entries(self):
        while self.is_running:
            await asyncio.sleep(0.1)
            if self.commit_index > self.last_applied:
                async with self.lock:
                    for i in range(self.last_applied + 1, self.commit_index + 1):
                        entry = self.log[i]
                        if self.commit_callback:
                            try:
                                if asyncio.iscoroutinefunction(self.commit_callback):
                                    await self.commit_callback(entry["command"])
                                else:
                                    self.commit_callback(entry["command"])
                            except Exception as e:
                                print(f"Error applying entry {i}: {e}")
                        self.last_applied = i

    async def _election_timer(self):
        while self.is_running:
            await asyncio.sleep(0.1)
            async with self.lock:
                if self.state != RaftState.LEADER:
                    if time.time() - self.last_heartbeat_received > self.election_timeout:
                        await self._start_election()

    async def _start_election(self):
        print(f"Node {self.node_id} starting election for term {self.current_term + 1}")
        self.state = RaftState.CANDIDATE
        self.current_term += 1
        self.voted_for = self.node_id
        self._save_state()
        self.last_heartbeat_received = time.time()
        self.election_timeout = self._get_new_election_timeout()
        
        votes = 1
        last_log_index = len(self.log) - 1
        last_log_term = self.log[last_log_index]["term"] if last_log_index >= 0 else 0
        
        tasks = []
        for peer in self.peers:
            tasks.append(self._send_request_vote(peer, self.current_term, self.node_id, last_log_index, last_log_term))
            
        if not tasks:
            # Single node cluster
            await self._become_leader()
            return

        results = await asyncio.gather(*tasks)
        
        async with self.lock:
            if self.state == RaftState.CANDIDATE:
                for granted in results:
                    if granted:
                        votes += 1
                
                if votes > (len(self.peers) + 1) / 2:
                    await self._become_leader()

    async def _become_leader(self):
        print(f"Node {self.node_id} became LEADER for term {self.current_term}")
        self.state = RaftState.LEADER
        for peer in self.peers:
            self.next_index[peer] = len(self.log)
            self.match_index[peer] = -1
        
        if self.heartbeat_task:
            self.heartbeat_task.cancel()
        self.heartbeat_task = asyncio.create_task(self._send_heartbeats())

    async def _send_heartbeats(self):
        while self.is_running and self.state == RaftState.LEADER:
            tasks = []
            for peer in self.peers:
                tasks.append(self._send_append_entries(peer))
            await asyncio.gather(*tasks)
            await asyncio.sleep(0.5)

    async def handle_request_vote(self, term: int, candidate_id: str, last_log_index: int, last_log_term: int):
        async with self.lock:
            if term > self.current_term:
                self._step_down(term)
            
            vote_granted = False
            if term == self.current_term and (self.voted_for is None or self.voted_for == candidate_id):
                my_last_log_index = len(self.log) - 1
                my_last_log_term = self.log[my_last_log_index]["term"] if my_last_log_index >= 0 else 0
                
                # Receiver implementation 2: If votedFor is null or candidateId, and candidate’s log is at
                # least as up-to-date as receiver’s log, grant vote
                if (last_log_term > my_last_log_term) or \
                   (last_log_term == my_last_log_term and last_log_index >= my_last_log_index):
                    vote_granted = True
                    self.voted_for = candidate_id
                    self.last_heartbeat_received = time.time()
                    self._save_state()
            
            return self.current_term, vote_granted

    async def handle_append_entries(self, term: int, leader_id: str, prev_log_index: int, prev_log_term: int, entries: List[Dict], leader_commit: int):
        async with self.lock:
            if term > self.current_term:
                self._step_down(term)
            
            if term < self.current_term:
                return self.current_term, False
            
            # If AppendEntries RPC received from new leader: convert to follower
            self.state = RaftState.FOLLOWER
            self.last_heartbeat_received = time.time()
            
            # Reply false if log doesn’t contain an entry at prevLogIndex whose term matches prevLogTerm
            if prev_log_index >= 0:
                if prev_log_index >= len(self.log) or self.log[prev_log_index]["term"] != prev_log_term:
                    return self.current_term, False
            elif prev_log_index < -1:
                return self.current_term, False
            
            # If an existing entry conflicts with a new one (same index but different terms),
            # delete the existing entry and all that follow it
            new_log_start = prev_log_index + 1
            for i, entry in enumerate(entries):
                idx = new_log_start + i
                if idx < len(self.log):
                    if self.log[idx]["term"] != entry["term"]:
                        self.log = self.log[:idx]
                        self.log.append(entry)
                else:
                    self.log.append(entry)
            
            self._save_state()
            
            # If leaderCommit > commitIndex, set commitIndex = min(leaderCommit, index of last new entry)
            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, len(self.log) - 1)
            
            return self.current_term, True

    def _step_down(self, new_term):
        self.current_term = new_term
        self.state = RaftState.FOLLOWER
        self.voted_for = None
        self._save_state()
        if self.heartbeat_task:
            self.heartbeat_task.cancel()
            self.heartbeat_task = None

    async def _send_request_vote(self, peer: str, term: int, candidate_id: str, last_log_index: int, last_log_term: int) -> bool:
        url = f"{peer}/raft/request_vote"
        data = {
            "term": term,
            "candidate_id": candidate_id,
            "last_log_index": last_log_index,
            "last_log_term": last_log_term
        }
        try:
            if self.mp:
                res = await self.mp.send_message(url, data, role="raft")
            else:
                async with aiohttp.ClientSession() as session:
                    async with session.post(url, json=data, timeout=1.5) as resp:
                        if resp.status == 200:
                            res = await resp.json()
                        else:
                            return False
            
            if res and isinstance(res, dict) and "term" in res and "vote_granted" in res:
                async with self.lock:
                    if res["term"] > self.current_term:
                        self._step_down(res["term"])
                        return False
                    return res["vote_granted"]
        except Exception:
            pass
        return False

    async def _send_append_entries(self, peer: str):
        async with self.lock:
            if self.state != RaftState.LEADER:
                return
            
            prev_log_index = self.next_index[peer] - 1
            prev_log_term = self.log[prev_log_index]["term"] if prev_log_index >= 0 else 0
            entries = self.log[self.next_index[peer]:]
            
            data = {
                "term": self.current_term,
                "leader_id": self.node_id,
                "prev_log_index": prev_log_index,
                "prev_log_term": prev_log_term,
                "entries": entries,
                "leader_commit": self.commit_index
            }
        
        url = f"{peer}/raft/append_entries"
        try:
            if self.mp:
                res = await self.mp.send_message(url, data, role="raft")
            else:
                async with aiohttp.ClientSession() as session:
                    async with session.post(url, json=data, timeout=1.5) as resp:
                        if resp.status == 200:
                            res = await resp.json()
                        else:
                            return
            
            if res and isinstance(res, dict) and "term" in res and "success" in res:
                async with self.lock:
                    if self.state != RaftState.LEADER:
                        return
                    
                    if res["term"] > self.current_term:
                        self._step_down(res["term"])
                        return
                    
                    if res["success"]:
                        self.next_index[peer] = prev_log_index + len(entries) + 1
                        self.match_index[peer] = self.next_index[peer] - 1
                        self._update_commit_index()
                    else:
                        # Optimization: decrement next_index and retry
                        self.next_index[peer] = max(0, self.next_index[peer] - 1)
        except Exception:
            pass

    def _update_commit_index(self):
        # If there exists an N > commitIndex, such that a majority of matchIndex[i] ≥ N,
        # and log[N].term == currentTerm: set commitIndex = N
        for n in range(len(self.log) - 1, self.commit_index, -1):
            if self.log[n]["term"] == self.current_term:
                count = 1 # Self
                for peer in self.peers:
                    if self.match_index.get(peer, -1) >= n:
                        count += 1
                if count > (len(self.peers) + 1) / 2:
                    self.commit_index = n
                    print(f"Node {self.node_id} updated commit index to {self.commit_index}")
                    break

    async def propose(self, command):
        async with self.lock:
            if self.state != RaftState.LEADER:
                return False
            
            self.log.append({"term": self.current_term, "command": command})
            self._save_state()
            print(f"Node {self.node_id} appended new entry: {command}")
            return True
