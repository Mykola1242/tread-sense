import csv
from datetime import datetime
from typing import List
from app.entities.agent_data import AgentData, Header, GpsData

class FileDatasource:
    def __init__(self, parking_path, traffic_path, env_path):
        self.paths = {"parking": parking_path, "traffic": traffic_path, "env": env_path}
        self.readers = {}
        self.files = {}

    def startReading(self):
        for key, path in self.paths.items():
            f = open(path, 'r')
            r = csv.reader(f)
            next(r) # пропуск заголовка
            self.files[key], self.readers[key] = f, r

    def _next_row(self, key):
        try:
            return next(self.readers[key])
        except StopIteration:
            self.files[key].seek(0)
            self.readers[key] = csv.reader(self.files[key])
            next(self.readers[key])
            return next(self.readers[key])

    def read(self) -> List[AgentData]:
        t = datetime.now()
        data = []
        
        # Environmental
        row = self._next_row("env")
        data.append(AgentData(header=Header(device_id="ENV-01", type="environmental", 
                    location=GpsData(latitude=float(row[2]), longitude=float(row[3]))),
                    payload={"co2": int(row[0]), "pm25": float(row[1])}, timestamp=t))
        
        # Parking
        row = self._next_row("parking")
        data.append(AgentData(header=Header(device_id="PK-01", type="parking", 
                    location=GpsData(latitude=float(row[1]), longitude=float(row[2]))),
                    payload={"empty_count": int(row[0])}, timestamp=t))
        
        # Traffic Light
        row = self._next_row("traffic")
        data.append(AgentData(header=Header(device_id="TL-01", type="traffic_light", 
                    location=GpsData(latitude=float(row[2]), longitude=float(row[3]))),
                    payload={"state": row[0], "timer": int(row[1])}, timestamp=t))
        
        return data

    def stopReading(self):
        for f in self.files.values(): f.close()