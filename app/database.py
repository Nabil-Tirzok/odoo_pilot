"""Database module for the CICD Orchestrator application.

This module sets up SQLAlchemy for database operations, including the creation
of the database engine, session factory, and base model class. It provides a
dependency function to manage database sessions for FastAPI routes, ensuring
proper connection handling for storing RabbitMQ events in the database.
"""

from sqlalchemy import create_engine
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session
from app.config import config as app_config
from contextlib import contextmanager

engine = create_engine(
    app_config.database_url,
    pool_pre_ping=True,
)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()


def get_db():
    """Provide a database session for FastAPI dependency injection.

    Yields a SQLAlchemy session for database operations, ensuring the session
    is properly closed after use. This is used in FastAPI routes to interact
    with the database for storing and retrieving RabbitMQ event data.

    Yields:
        Session: A SQLAlchemy database session.

    Example:
        async def endpoint(db: Session = Depends(get_db)):
            # Use db for database operations
    """
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def get_background_db() -> Session:
    """Create a new session for background tasks."""
    db = SessionLocal()
    return db


@contextmanager
def background_db_session():
    """Context manager for background tasks (backup subsystem)."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
