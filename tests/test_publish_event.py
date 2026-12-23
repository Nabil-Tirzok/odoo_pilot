"""Test suite for verifying event publishing and database persistence.

This test module ensures that when an event is published using the
`send_event` helper, it is correctly persisted to the database via the
SQLAlchemy ORM model.

Dependencies:
    - pytest: for test structure and fixtures
    - app.database: provides the database session
    - app.models: SQLAlchemy models
    - tests.helpers: includes helper functions like `send_event`
"""

import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
import json
import pytest
from tests.helpers import send_event
from app.database import SessionLocal
from app.models import Event


@pytest.fixture(scope="session", autouse=True)
def setup_db():
    """Ensure database schema is created before tests run."""
    Event.metadata.create_all(bind=SessionLocal().bind)


def test_send_event_flow():
    """Test the full event flow from sending to database insertion."""
    payload = {
        "CLIENT_NAME": "client123",
        "RANDOM_ID": "abc123",
        "ODOO_VERSION": "15",
        "MASTER_DB": "odoo_master",
        "POSTGRES_PASSWORD": "odoo123",
        "ODOO_ADMIN_PASSWD": "odoo123",
        "SUB_DOMAIN": "abc",
        "RECIPE_DB": "./assets/orient.zip"
    }

    # Simulate sending the event
    send_event(payload)

    # Verify it was stored in the database
    db = SessionLocal()
    row = db.query(Event).order_by(Event.id.desc()).first()

    assert row is not None, "Event was not saved in the database"
    assert json.loads(str(row.event_data)) == payload, "Stored event data does not match"
    db.close()
