from fastapi import FastAPI
from sqlalchemy import insert
from app.entities.processed_agent_data import ProcessedAgentData
from store.database import engine, processed_agent_data

app = FastAPI()

@app.post("/processed_agent_data/")
async def save(data: ProcessedAgentData):
    query = insert(processed_agent_data).values(
        device_id=data.agent_data.header.device_id,
        type=data.agent_data.header.type,
        location=data.agent_data.header.location.model_dump(),
        payload=data.agent_data.payload,
        road_state=data.road_state,
        timestamp=data.agent_data.timestamp
    )
    with engine.connect() as conn:
        conn.execute(query)
        conn.commit()
    return {"status": "ok"}