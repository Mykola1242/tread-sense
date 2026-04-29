from sqlalchemy import create_engine, MetaData, Table, Column, Integer, String, DateTime
from sqlalchemy.dialects.postgresql import JSONB
import config

engine = create_engine(config.DB_URL)
metadata = MetaData()

processed_agent_data = Table(
    "processed_agent_data",
    metadata,
    Column("id", Integer, primary_key=True),
    Column("device_id", String),
    Column("type", String),
    Column("location", JSONB),
    Column("payload", JSONB),
    Column("road_state", String),
    Column("timestamp", DateTime)
)