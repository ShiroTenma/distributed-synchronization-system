import os
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

class Config:
    NODE_ID = os.getenv("NODE_ID", "default_node")
    NODE_PORT = int(os.getenv("NODE_PORT") or os.getenv("PORT") or 8000)
    PEER_NODES = os.getenv("PEER_NODES", "").split(",")
    REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
    REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
    SECRET_KEY = os.getenv("SECRET_KEY", "default_secret")
