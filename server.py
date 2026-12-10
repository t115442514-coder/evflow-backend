import sqlite3, uuid, json
from datetime import datetime, timedelta
from typing import Optional
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

app = FastAPI()
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

def get_db():
    c = sqlite3.connect("evflow.db")
    c.row_factory = sqlite3.Row
    return c

def init():
    c = get_db()
    c.execute("CREATE TABLE IF NOT EXISTS stations(id TEXT PRIMARY KEY,name TEXT,operator TEXT,lat REAL,lon REAL,total_chargers INT,available_chargers INT,queue_length INT,power_kw INT,price_per_kwh REAL,connectors TEXT,fault INT DEFAULT 0)")
    c.execute("CREATE TABLE IF NOT EXISTS reservations(reservation_id TEXT PRIMARY KEY,station_id TEXT,connector_id TEXT,expires_at TEXT,status TEXT)")
    if c.execute("SELECT COUNT(*) FROM stations").fetchone()[0] == 0:
        c.executemany("INSERT INTO stations VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", [
            ("tp-1", "Tesla / CCS2 台北信義新光超充站", "第三方快充聯盟", 25.036, 121.5675, 6, 0, 4, 250, 10.5, '["CCS2"]', 0),
            ("tp-2", "U-POWER 台北大安敦南旗艦超充站", "U-POWER 旭電馳科研", 25.0265, 121.5492, 8, 3, 0, 360, 9.0, '["CCS1","CCS2"]', 0),
            ("tp-3", "EVOASIS 台北建國北路高架超充站", "EVOASIS 源點科技", 25.0485, 121.5372, 6, 2, 0, 180, 8.2, '["CCS1","CCS2"]', 0),
            ("tp-4", "TAIL 特爾電力 台北大安森林超充站", "TAIL 特爾電力", 25.0305, 121.5355, 4, 1, 1, 200, 8.8, '["CCS1","CCS2"]', 0),
        ])
    c.commit()
    c.close()

init()

class Mgr:
    def __init__(self): self.a = []
    async def conn(self, w): await w.accept(); self.a.append(w)
    def disc(self, w):
        if w in self.a: self.a.remove(w)
    async def bcast(self):
        d = all_st()
        for w in list(self.a):
            try: await w.send_json(d)
            except: self.disc(w)

m = Mgr()

def all_st():
    c = get_db()
    now = datetime.now().isoformat()
    for r in c.execute("SELECT * FROM reservations WHERE status='ACTIVE' AND expires_at<?", (now,)).fetchall():
        c.execute("UPDATE reservations SET status='EXPIRED' WHERE reservation_id=?", (r["reservation_id"],))
        c.execute("UPDATE stations SET available_chargers=MIN(total_chargers,available_chargers+1) WHERE id=?", (r["station_id"],))
    c.commit()
    rows = c.execute("SELECT * FROM stations").fetchall()
    c.close()
    return [{"id": r["id"], "name": r["name"], "operator": r["operator"], "lat": r["lat"], "lon": r["lon"], "totalChargers": r["total_chargers"], "availableChargers": r["available_chargers"], "queueLength": r["queue_length"], "powerKw": r["power_kw"], "pricePerKwh": r["price_per_kwh"], "connectors": json.loads(r["connectors"]), "fault": bool(r["fault"])} for r in rows]

@app.get("/api/v1/stations")
def gs(lat: Optional[float] = None, lon: Optional[float] = None, region: Optional[str] = None):
    return all_st()

class TU(BaseModel):
    station_id: str
    available_chargers: int
    queue_length: int = 0
    fault: bool = False

@app.post("/api/v1/ocpp/telemetry")
async def ut(p: TU):
    c = get_db()
    cur = c.execute("UPDATE stations SET available_chargers=?,queue_length=?,fault=? WHERE id=?", (p.available_chargers, p.queue_length, int(p.fault), p.station_id))
    c.commit()
    c.close()
    if cur.rowcount == 0: raise HTTPException(404, "Not found")
    await m.bcast()
    return {"status": "ok"}

class RR(BaseModel):
    station_id: str
    connector_id: str
    expire_minutes: int = 15

@app.post("/api/v1/reservations")
async def cr(q: RR):
    c = get_db()
    st = c.execute("SELECT * FROM stations WHERE id=?", (q.station_id,)).fetchone()
    if not st or st["fault"] or st["available_chargers"] <= 0:
        c.close()
        raise HTTPException(400, "No charger")
    rid = f"EV-{uuid.uuid4().hex[:6].upper()}"
    exp = (datetime.now() + timedelta(minutes=q.expire_minutes)).isoformat()
    c.execute("INSERT INTO reservations VALUES(?,?,?,?,?)", (rid, q.station_id, q.connector_id, exp, "ACTIVE"))
    c.execute("UPDATE stations SET available_chargers=available_chargers-1 WHERE id=?", (q.station_id,))
    c.commit()
    c.close()
    await m.bcast()
    return {"reservation_id": rid}

@app.websocket("/ws/telemetry")
async def wse(w: WebSocket):
    await m.conn(w)
    try:
        while True: await w.receive_text()
    except WebSocketDisconnect:
        m.disc(w)