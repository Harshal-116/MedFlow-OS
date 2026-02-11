import asyncio
import json
import time
import random
import sqlite3
from datetime import datetime, timedelta
from typing import List
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

app = FastAPI()

# --- 1. DATABASE SETUP ---
def init_db():
    conn = sqlite3.connect("hospital.db")
    cursor = conn.cursor()
    cursor.execute('''CREATE TABLE IF NOT EXISTS patients (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT,
        phone TEXT,
        severity INTEGER, 
        type TEXT, 
        appt_time TEXT, 
        status TEXT, -- 'waiting', 'admitted', 'discharged'
        entry_timestamp REAL
    )''')
    conn.commit()
    conn.close()

init_db()

# --- 2. GLOBAL STATE ---
hospital_state = {
    "beds": [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0], # All start free
    "completed_times": [12, 15, 10, 18, 14], 
    "hourly_counts": {i: 0 for i in range(24)}
}

class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []
    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)
    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)
    async def broadcast(self, message: dict):
        for connection in self.active_connections:
            try: await connection.send_text(json.dumps(message))
            except: pass

manager = ConnectionManager()

# --- 3. HELPER FUNCTIONS ---
def get_moving_avg():
    return sum(hospital_state["completed_times"]) / 5

def get_queue_count():
    conn = sqlite3.connect("hospital.db")
    cursor = conn.cursor()
    cursor.execute("SELECT COUNT(*) FROM patients WHERE status='waiting' AND type='walk-in'")
    count = cursor.fetchone()[0]
    conn.close()
    return count

def predict_peak_hour():
    if not any(hospital_state["hourly_counts"].values()): return "Gathering Data..."
    peak = max(hospital_state["hourly_counts"], key=hospital_state["hourly_counts"].get)
    return f"{peak}:00 - {peak+1}:00"

# --- 4. ROUTES ---
@app.get("/")
async def get():
    # Change this line:
    with open("index.html", "r", encoding="utf-8") as f: 
        return HTMLResponse(content=f.read())

# NEW: Wait-From-Anywhere Mobile Portal
@app.get("/mobile/{phone}")
async def get_patient_status(phone: str):
    conn = sqlite3.connect("hospital.db")
    cursor = conn.cursor()
    
    # Check if patient exists and is waiting
    cursor.execute("SELECT name, entry_timestamp, severity FROM patients WHERE phone = ? AND status='waiting'", (phone,))
    patient = cursor.fetchone()
    
    if not patient:
        conn.close()
        return HTMLResponse("<h1 style='color:red; text-align:center; font-family:sans-serif;'>No active waiting status found.</h1>")

    name, entry_time, severity = patient
    
    # Calculate Position
    cursor.execute("SELECT COUNT(*) FROM patients WHERE status='waiting' AND entry_timestamp < ?", (entry_time,))
    position = cursor.fetchone()[0] + 1
    conn.close()

    wait_time = round(get_moving_avg() * position)
    color = "#ef4444" if severity == 0 else "#3b82f6"

    # Mobile UI
    html_content = f"""
    <html>
    <body style="background:#0f172a; color:white; font-family:sans-serif; text-align:center; padding:20px;">
        <div style="background:{color}; padding:20px; border-radius:15px; margin-bottom:20px;">
            <h2>Hello, {name}</h2>
            <p>Severity Code: {severity}</p>
        </div>
        <div style="background:#1e293b; padding:30px; border-radius:15px;">
            <p style="color:#94a3b8; font-size:14px; text-transform:uppercase;">Your Position</p>
            <h1 style="font-size:60px; margin:0;">{position}</h1>
            <hr style="border-color:#334155; margin:20px 0;">
            <p style="color:#94a3b8; font-size:14px; text-transform:uppercase;">Est. Wait Time</p>
            <h2 style="font-size:30px; margin:10px 0;">{wait_time} mins</h2>
        </div>
        <p style="margin-top:20px; color:#64748b;">Do not close this page. Auto-refreshing...</p>
        <script>setTimeout(function(){{ location.reload(); }}, 10000);</script>
    </body>
    </html>
    """
    return HTMLResponse(content=html_content)

# --- 5. WEBSOCKET LOGIC ---
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        await manager.broadcast({"type": "update", "data": {}, "notification": "System Online"})
        
        while True:
            data = await websocket.receive_text()
            msg = json.loads(data)
            conn = sqlite3.connect("hospital.db")
            cursor = conn.cursor()
            notification = ""
            
            # ACTION: Add Patient (With Auto-Bed Logic)
            if msg["action"] == "add_patient":
                severity = int(msg["severity"])
                name = msg["name"]
                status = "waiting"
                
                # CRITICAL LOGIC: Try to assign bed immediately
                if severity < 2: # 0 (Critical) or 1 (Urgent)
                    if 0 in hospital_state["beds"]:
                        bed_idx = hospital_state["beds"].index(0)
                        hospital_state["beds"][bed_idx] = 1 # Occupy Bed
                        status = "admitted"
                        notification = f"🚨 URGENT: {name} auto-assigned to Bed {bed_idx+1}!"
                    else:
                        notification = f"⚠️ {name} added to Priority Queue (No Beds Free)."
                else:
                    notification = f"Patient {name} added to Queue."

                cursor.execute("INSERT INTO patients (name, phone, severity, type, status, entry_timestamp) VALUES (?, ?, ?, 'walk-in', ?, ?)", 
                               (name, msg.get("phone"), severity, status, time.time()))
                conn.commit()
                hospital_state["hourly_counts"][datetime.now().hour] += 1

            # ACTION: Discharge
            elif msg["action"] == "discharge_patient":
                # Only discharge "waiting" patients from the queue to simulate flow
                cursor.execute("SELECT id, name, phone FROM patients WHERE status='waiting' ORDER BY severity ASC, entry_timestamp ASC LIMIT 1")
                row = cursor.fetchone()
                if row:
                    cursor.execute("UPDATE patients SET status='discharged' WHERE id=?", (row[0],))
                    conn.commit()
                    hospital_state["completed_times"].pop(0)
                    hospital_state["completed_times"].append(random.randint(8, 20))
                    
                    # SIMULATED SMS
                    notification = f"📱 SMS SENT to {row[2]}: 'Please proceed to Triage. You are next!'"
                else:
                    notification = "Queue is empty."

            elif msg["action"] == "toggle_bed":
                idx = msg["index"]
                hospital_state["beds"][idx] = (hospital_state["beds"][idx] + 1) % 3

            conn.close()

            # Broadcast Updates
            q_len = get_queue_count()
            await manager.broadcast({
                "type": "update",
                "data": {
                    "avg_wait": round(get_moving_avg() * q_len),
                    "beds": hospital_state["beds"],
                    "queue_len": q_len,
                    "peak_hour": predict_peak_hour()
                },
                "notification": notification
            })

    except WebSocketDisconnect:
        manager.disconnect(websocket)