import pytest
import os
import json
from src.consensus.raft import Raft, RaftState

@pytest.fixture
def raft_node(tmp_path):
    storage_file = tmp_path / "raft_state.json"
    node_id = "node1"
    peers = ["node2:8002", "node3:8003"]
    raft = Raft(node_id, peers, str(storage_file))
    return raft

def test_raft_initialization(raft_node):
    """Test that Raft initializes with correct default values."""
    assert raft_node.node_id == "node1"
    assert "node2:8002" in raft_node.peers
    assert "node3:8003" in raft_node.peers
    assert raft_node.state == RaftState.FOLLOWER
    assert raft_node.current_term == 0
    assert raft_node.voted_for is None
    assert len(raft_node.log) == 0

def test_raft_load_state(tmp_path):
    """Test that Raft can load existing state from a file."""
    storage_file = tmp_path / "raft_state_load.json"
    initial_state = {
        "current_term": 5,
        "voted_for": "node2",
        "log": [{"term": 1, "command": "test"}]
    }
    
    with open(storage_file, 'w') as f:
        json.dump(initial_state, f)
        
    raft = Raft("node1", [], str(storage_file))
    
    assert raft.current_term == 5
    assert raft.voted_for == "node2"
    assert len(raft.log) == 1
    
def test_raft_save_state(tmp_path):
    """Test that Raft saves state correctly."""
    storage_file = tmp_path / "raft_state_save.json"
    raft = Raft("node1", [], str(storage_file))
    
    raft.current_term = 10
    raft.voted_for = "node3"
    raft.log = [{"term": 10, "command": "save_test"}]
    
    raft._save_state()
    
    with open(storage_file, 'r') as f:
        saved_state = json.load(f)
        
    assert saved_state["current_term"] == 10
    assert saved_state["voted_for"] == "node3"
    assert len(saved_state["log"]) == 1
    assert saved_state["log"][0]["command"] == "save_test"
