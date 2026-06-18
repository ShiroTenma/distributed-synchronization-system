import aiohttp
import asyncio
import json
import base64
import hashlib
from cryptography.fernet import Fernet
from aiohttp import web
from src.utils.config import Config

class MessagePassing:
    def __init__(self, secret_key: str):
        # Fernet key must be 32 url-safe base64-encoded bytes.
        # We derive it from the secret_key to ensure it's always valid.
        key = hashlib.sha256(secret_key.encode()).digest()
        self.fernet = Fernet(base64.urlsafe_b64encode(key))

    def _encrypt(self, data: str) -> str:
        return self.fernet.encrypt(data.encode()).decode()

    def _decrypt(self, data: str) -> str:
        return self.fernet.decrypt(data.encode()).decode()

    async def send_message(self, url: str, message: dict, role: str = None):
        """Sends an encrypted message to the specified URL."""
        if role:
            message['role'] = role
        
        data_to_encrypt = json.dumps(message)
        encrypted_data = self._encrypt(data_to_encrypt)
        
        headers = {'Content-Type': 'text/plain'}
        if role:
            headers['X-Node-Role'] = role
            
        async with aiohttp.ClientSession() as session:
            try:
                async with session.post(url, data=encrypted_data, headers=headers) as response:
                    if response.status == 200:
                        try:
                            return await response.json()
                        except:
                            return await response.text()
                    else:
                        text = await response.text()
                        return {"error": f"HTTP {response.status}", "details": text}
            except Exception as e:
                print(f"Error sending message to {url}: {e}")
                return None

    async def receive_message(self, request: aiohttp.web.Request):
        """Receives and decrypts an incoming message."""
        if 'decrypted_message' in request:
            return request['decrypted_message']
            
        encrypted_data = await request.text()
        decrypted_data = self._decrypt(encrypted_data)
        return json.loads(decrypted_data)

@web.middleware
async def RBACMiddleware(request, handler):
    # Skip RBAC for non-API routes if any (e.g., health checks, metrics)
    if request.path.startswith('/health') or request.path.startswith('/metrics'):
        return await handler(request)

    # Check X-Node-Role header
    role = request.headers.get('X-Node-Role')
    
    # Check for MessagePassing instance in app
    mp = request.app.get('message_passing')
    
    if not role and mp:
        try:
            body = await request.text()
            if body:
                decrypted_data = mp._decrypt(body)
                message = json.loads(decrypted_data)
                role = message.get('role')
                request['decrypted_message'] = message
        except Exception:
            pass

    if not role:
        return web.json_response({"error": "Unauthorized: Missing role"}, status=403)
    
    request['role'] = role
    return await handler(request)
