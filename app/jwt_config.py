from fastapi import HTTPException, Security
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
import logging
import jwt, datetime
from app.config import config as app_config

logger = logging.getLogger(__name__)

ALGORITHM = "HS256"

security = HTTPBearer()

def create_jwt() -> str:
    payload = {
        "sub": "pilot-app",
        "exp": datetime.datetime.now(app_config.app_zone_info) + datetime.timedelta(minutes=10)
    }
    token = jwt.encode(payload, app_config.jwt_secret, algorithm=ALGORITHM)
    return token

def verify_jwt(credentials: HTTPAuthorizationCredentials = Security(security)):
    token = credentials.credentials
    try:
        payload = jwt.decode(token, app_config.jwt_secret, algorithms=[ALGORITHM])
        return payload
    except jwt.ExpiredSignatureError:
        logger.warning("JWT token has expired")
        raise HTTPException(status_code=401, detail="Token expired")
    except jwt.InvalidTokenError:
        logger.warning("Invalid JWT token")
        raise HTTPException(status_code=401, detail="Invalid token")
    
