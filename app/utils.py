import uuid
import os
import base64
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.exceptions import InvalidTag


from app.config import config as app_config
from app.enums import TXNSource


def generate_txn_id(source: TXNSource) -> str:
    """
    Generate a unique transaction ID with source prefix.
    
    Examples:
        api-550e8400-e29b-41d4-a716-446655440000
        scheduler-550e8400-e29b-41d4-a716-446655440000
    """
    return f"{source.value}-{uuid.uuid4()}"

def encrypt_v1(plaintext: str) -> str:
    """
    Encrypt string → 'v1:AES-GCM:base64(nonce[12] + ciphertext)'
    Example: 'v1:AES-GCM:ABC123def456...'
    """
    
    aesgcm = AESGCM(app_config.pilot_master_key)
    nonce = os.urandom(12)  # 96-bit nonce for GCM
    ciphertext = aesgcm.encrypt(nonce, plaintext.encode('utf-8'), None)
    blob = base64.b64encode(nonce + ciphertext).decode('ascii')
    return f"v1:AES-GCM:{blob}"

def decrypt_v1(encrypted_blob: str) -> str:
    """
    Decrypt 'v1:AES-GCM:base64(...)' → plaintext string.
    Raises ValueError on failure.
    """
    if not app_config.pilot_master_key:
        raise RuntimeError("Crypto not initialized.")
    
    try:
        version, algo, b64_data = encrypted_blob.split(':', 2)
    except ValueError:
        raise ValueError("Invalid encrypted blob format")
    
    if version != 'v1' or algo != 'AES-GCM':
        raise ValueError(f"Unsupported encryption: {version}:{algo}")
    
    try:
        data = base64.b64decode(b64_data)
        if len(data) < 12:
            raise ValueError("Truncated data")
        nonce, ciphertext = data[:12], data[12:]
        
        aesgcm = AESGCM(app_config.pilot_master_key)
        plaintext = aesgcm.decrypt(nonce, ciphertext, None)
        return plaintext.decode('utf-8')
    except (InvalidTag, ValueError, UnicodeDecodeError) as e:
        raise ValueError(f"Decryption failed: {type(e).__name__}") from e