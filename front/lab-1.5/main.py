import threading
import time
from typing import List, Dict, Optional
import requests
from kivy.app import App
from kivy.clock import Clock, mainthread
from kivy_garden.mapview import MapMarker, MapView
from lineMapLayer import LineMapLayer


class MapViewApp(App):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.store_url = "http://127.0.0.1:8000/processed_agent_data/"

        self.points: List[Dict] = []
        self.current_index = 0
        self.car_marker: Optional[MapMarker] = None

        # Списки та множини для маркерів
        self.pothole_markers = []
        self.bump_markers = []
        self.marked_potholes = set()
        self.marked_bumps = set()

        self.route_points = []
        self.line_layer = None

        # Налаштування порогів (z ~ 16500)
        self.gravity_baseline = 16530.0
        self.pothole_threshold = 20.0
        self.bump_threshold = 8.0


        self.use_store = True
        self.store_poll_interval = 2.0
        self.store_thread_running = False

    def build(self):
        # Початковий центр на Києві
        self.mapview = MapView(zoom=16, lat=50.4501, lon=30.5234)
        return self.mapview

    def on_start(self):
        self.line_layer = LineMapLayer()
        self.mapview.add_layer(self.line_layer)
        Clock.schedule_interval(self.update, 1)
        if self.use_store:
            self.start_store_polling()

    def update(self, *args):
        if not self.points or self.current_index >= len(self.points):
            return

        point = self.points[self.current_index]
        self.update_car_marker(point)

        # Малюємо лінію
        self.route_points.append((point["lat"], point["lon"]))
        self.line_layer.set_points(self.route_points)

        # Перевіряємо на ями
        self.check_road_quality(point)
        self.current_index += 1

    def check_road_quality(self, point: Dict):
        az = point["az"]
        delta_z = abs(az - self.gravity_baseline)

        # Створюємо унікальний ключ для координати, щоб не ставити маркери один на одного
        coord_key = (round(point["lat"], 5), round(point["lon"], 5))

        # 1. Перевірка на червону яму (Pothole)
        if delta_z >= self.pothole_threshold:
            if coord_key not in self.marked_potholes:
                marker = MapMarker(
                    lat=point["lat"],
                    lon=point["lon"],
                    source="pothole.png"
                )
                marker.size = (18, 18)  # Зменшений розмір
                self.mapview.add_marker(marker)
                self.pothole_markers.append(marker)
                self.marked_potholes.add(coord_key)

        # 2. Перевірка на жовту нерівність (Bump)
        elif delta_z >= self.bump_threshold:
            # Перевіряємо, щоб тут вже не було жовтого значка
            if coord_key not in self.marked_bumps:
                marker = MapMarker(
                    lat=point["lat"],
                    lon=point["lon"],
                    source="bump.png"
                )
                marker.size = (18, 18)  # Зменшений розмір
                self.mapview.add_marker(marker)
                self.bump_markers.append(marker)
                self.marked_bumps.add(coord_key)

    def update_car_marker(self, point: Dict):
        if self.car_marker is None:
            self.car_marker = MapMarker(lat=point["lat"], lon=point["lon"], source="car.png")
            self.car_marker.size = (25, 25)  # БУЛО (40, 40), тепер менше
            self.mapview.add_marker(self.car_marker)
        else:
            self.car_marker.lat = point["lat"]
            self.car_marker.lon = point["lon"]

    def start_store_polling(self):
        self.store_thread_running = True
        threading.Thread(target=self.poll_store_loop, daemon=True).start()

    def poll_store_loop(self):
        while self.store_thread_running:
            try:
                response = requests.get(self.store_url, timeout=5)
                if response.status_code == 200:
                    self.update_points_from_store(response.json())
            except Exception as e:
                print(f"Poll error: {e}")
            time.sleep(self.store_poll_interval)

    @mainthread
    def update_points_from_store(self, data: List[Dict]):
        if not isinstance(data, list): return

        existing_ts = {p["timestamp"] for p in self.points}
        new_entries = []

        for row in data:
            ts = row.get("timestamp")
            if ts not in existing_ts:
                try:
                    new_entries.append({
                        "timestamp": ts,
                        "lat": float(row["longitude"]),
                        "lon": float(row["latitude"]),
                        "az": float(row.get("z", 16530.0))
                    })
                except:
                    continue

        if new_entries:
            new_entries.sort(key=lambda x: x["timestamp"])
            self.points.extend(new_entries)

    def on_stop(self):
        self.store_thread_running = False


if __name__ == '__main__':
    MapViewApp().run()