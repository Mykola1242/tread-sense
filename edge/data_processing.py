from app.entities.agent_data import AgentData
from app.entities.processed_agent_data import ProcessedAgentData

def process_agent_data(agent_data: AgentData) -> ProcessedAgentData:
    tp = agent_data.header.type
    pl = agent_data.payload
    state = "normal"

    if tp == "environmental":
        state = "danger" if pl.get("co2", 0) > 1000 else "clear"
    elif tp == "parking":
        state = "full" if pl.get("empty_count") == 0 else "available"
    elif tp == "traffic_light":
        state = "changing" if pl.get("timer", 0) < 5 else "stable"

    return ProcessedAgentData(road_state=state, agent_data=agent_data)