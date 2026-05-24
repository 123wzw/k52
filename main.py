from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Depends, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from sqlalchemy.orm import Session
from pydantic import BaseModel
from typing import List, Optional
from datetime import datetime
import json
import asyncio
import io
import csv

from database import get_db, init_db, Recording, Frame, Keyframe

app = FastAPI(title="Robot Arm Control API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class JointState(BaseModel):
    joint_1: float = 0.0
    joint_2: float = 0.0
    joint_3: float = 0.0
    joint_4: float = 0.0
    joint_5: float = 0.0
    joint_6: float = 0.0


class RecordingCreate(BaseModel):
    name: str
    description: Optional[str] = None


class RecordingInfo(BaseModel):
    id: int
    name: str
    description: Optional[str]
    created_at: datetime
    duration: float
    frame_count: int

    class Config:
        from_attributes = True


class FrameData(BaseModel):
    timestamp: float
    joint_1: float
    joint_2: float
    joint_3: float
    joint_4: float
    joint_5: float
    joint_6: float


class RecordingWithFrames(RecordingInfo):
    frames: List[FrameData]
    keyframes: List[KeyframeData]


class KeyframeData(BaseModel):
    timestamp: float
    name: str
    description: Optional[str] = None
    joint_1: float
    joint_2: float
    joint_3: float
    joint_4: float
    joint_5: float
    joint_6: float


class RecordingSaveRequest(BaseModel):
    recording: RecordingCreate
    frames: List[FrameData]
    keyframes: Optional[List[KeyframeData]] = None


class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []
        self.frontend_connections: List[WebSocket] = []
        self.ros_connections: List[WebSocket] = []
        
        self._pending_ros_message: Optional[dict] = None
        self._pending_frontend_message: Optional[dict] = None
        self._ros_send_lock = asyncio.Lock()
        self._frontend_send_lock = asyncio.Lock()
        self._send_interval = 0.033

    async def connect(self, websocket: WebSocket, client_type: str = "general"):
        await websocket.accept()
        self.active_connections.append(websocket)
        if client_type == "frontend":
            self.frontend_connections.append(websocket)
        elif client_type == "ros":
            self.ros_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)
        if websocket in self.frontend_connections:
            self.frontend_connections.remove(websocket)
        if websocket in self.ros_connections:
            self.ros_connections.remove(websocket)

    async def broadcast_to_ros(self, message: dict):
        self._pending_ros_message = message
        
        if not self._ros_send_lock.locked():
            async with self._ros_send_lock:
                while self._pending_ros_message is not None:
                    msg = self._pending_ros_message
                    self._pending_ros_message = None
                    
                    disconnected = []
                    for connection in self.ros_connections:
                        try:
                            await connection.send_json(msg)
                        except Exception:
                            disconnected.append(connection)
                    
                    for conn in disconnected:
                        self.disconnect(conn)
                    
                    await asyncio.sleep(self._send_interval)

    async def broadcast_to_frontend(self, message: dict):
        self._pending_frontend_message = message
        
        if not self._frontend_send_lock.locked():
            async with self._frontend_send_lock:
                while self._pending_frontend_message is not None:
                    msg = self._pending_frontend_message
                    self._pending_frontend_message = None
                    
                    disconnected = []
                    for connection in self.frontend_connections:
                        try:
                            await connection.send_json(msg)
                        except Exception:
                            disconnected.append(connection)
                    
                    for conn in disconnected:
                        self.disconnect(conn)
                    
                    await asyncio.sleep(self._send_interval)


manager = ConnectionManager()


@app.on_event("startup")
async def startup_event():
    init_db()


@app.websocket("/ws/frontend")
async def websocket_frontend(websocket: WebSocket):
    await manager.connect(websocket, client_type="frontend")
    try:
        while True:
            data = await websocket.receive_json()
            await manager.broadcast_to_ros(data)
    except WebSocketDisconnect:
        manager.disconnect(websocket)
    except Exception as e:
        print(f"Frontend WebSocket error: {e}")
        manager.disconnect(websocket)


@app.websocket("/ws/ros")
async def websocket_ros(websocket: WebSocket):
    await manager.connect(websocket, client_type="ros")
    try:
        while True:
            data = await websocket.receive_json()
            await manager.broadcast_to_frontend(data)
    except WebSocketDisconnect:
        manager.disconnect(websocket)
    except Exception as e:
        print(f"ROS WebSocket error: {e}")
        manager.disconnect(websocket)


@app.post("/api/recordings", response_model=RecordingInfo)
def create_recording(request: RecordingSaveRequest, db: Session = Depends(get_db)):
    recording = request.recording
    frames = request.frames
    keyframes = request.keyframes or []
    
    db_recording = Recording(
        name=recording.name,
        description=recording.description,
        duration=frames[-1].timestamp if frames else 0.0
    )
    db.add(db_recording)
    db.flush()

    for frame in frames:
        db_frame = Frame(
            recording_id=db_recording.id,
            timestamp=frame.timestamp,
            joint_1=frame.joint_1,
            joint_2=frame.joint_2,
            joint_3=frame.joint_3,
            joint_4=frame.joint_4,
            joint_5=frame.joint_5,
            joint_6=frame.joint_6,
        )
        db.add(db_frame)

    for kf in keyframes:
        db_keyframe = Keyframe(
            recording_id=db_recording.id,
            timestamp=kf.timestamp,
            name=kf.name,
            description=kf.description,
            joint_1=kf.joint_1,
            joint_2=kf.joint_2,
            joint_3=kf.joint_3,
            joint_4=kf.joint_4,
            joint_5=kf.joint_5,
            joint_6=kf.joint_6,
        )
        db.add(db_keyframe)

    db.commit()
    db.refresh(db_recording)

    return RecordingInfo(
        id=db_recording.id,
        name=db_recording.name,
        description=db_recording.description,
        created_at=db_recording.created_at,
        duration=db_recording.duration,
        frame_count=len(frames)
    )


@app.get("/api/recordings", response_model=List[RecordingInfo])
def get_recordings(db: Session = Depends(get_db)):
    recordings = db.query(Recording).order_by(Recording.created_at.desc()).all()
    result = []
    for rec in recordings:
        frame_count = db.query(Frame).filter(Frame.recording_id == rec.id).count()
        result.append(RecordingInfo(
            id=rec.id,
            name=rec.name,
            description=rec.description,
            created_at=rec.created_at,
            duration=rec.duration,
            frame_count=frame_count
        ))
    return result


@app.get("/api/recordings/{recording_id}", response_model=RecordingWithFrames)
def get_recording(recording_id: int, db: Session = Depends(get_db)):
    recording = db.query(Recording).filter(Recording.id == recording_id).first()
    if not recording:
        raise HTTPException(status_code=404, detail="Recording not found")

    frames = db.query(Frame).filter(Frame.recording_id == recording_id).order_by(Frame.timestamp).all()
    frame_data = [
        FrameData(
            timestamp=f.timestamp,
            joint_1=f.joint_1,
            joint_2=f.joint_2,
            joint_3=f.joint_3,
            joint_4=f.joint_4,
            joint_5=f.joint_5,
            joint_6=f.joint_6,
        )
        for f in frames
    ]

    keyframes = db.query(Keyframe).filter(Keyframe.recording_id == recording_id).order_by(Keyframe.timestamp).all()
    keyframe_data = [
        KeyframeData(
            timestamp=kf.timestamp,
            name=kf.name,
            description=kf.description,
            joint_1=kf.joint_1,
            joint_2=kf.joint_2,
            joint_3=kf.joint_3,
            joint_4=kf.joint_4,
            joint_5=kf.joint_5,
            joint_6=kf.joint_6,
        )
        for kf in keyframes
    ]

    return RecordingWithFrames(
        id=recording.id,
        name=recording.name,
        description=recording.description,
        created_at=recording.created_at,
        duration=recording.duration,
        frame_count=len(frames),
        frames=frame_data,
        keyframes=keyframe_data
    )


@app.get("/api/recordings/{recording_id}/keyframes", response_model=List[KeyframeData])
def get_keyframes(recording_id: int, db: Session = Depends(get_db)):
    recording = db.query(Recording).filter(Recording.id == recording_id).first()
    if not recording:
        raise HTTPException(status_code=404, detail="Recording not found")

    keyframes = db.query(Keyframe).filter(Keyframe.recording_id == recording_id).order_by(Keyframe.timestamp).all()
    return [
        KeyframeData(
            timestamp=kf.timestamp,
            name=kf.name,
            description=kf.description,
            joint_1=kf.joint_1,
            joint_2=kf.joint_2,
            joint_3=kf.joint_3,
            joint_4=kf.joint_4,
            joint_5=kf.joint_5,
            joint_6=kf.joint_6,
        )
        for kf in keyframes
    ]


@app.get("/api/recordings/{recording_id}/export/csv")
def export_recording_csv(recording_id: int, db: Session = Depends(get_db)):
    recording = db.query(Recording).filter(Recording.id == recording_id).first()
    if not recording:
        raise HTTPException(status_code=404, detail="Recording not found")

    frames = db.query(Frame).filter(Frame.recording_id == recording_id).order_by(Frame.timestamp).all()
    keyframes = db.query(Keyframe).filter(Keyframe.recording_id == recording_id).order_by(Keyframe.timestamp).all()
    keyframe_dict = {kf.timestamp: kf.name for kf in keyframes}

    output = io.StringIO()
    writer = csv.writer(output)
    
    writer.writerow([
        'timestamp', 'joint_1', 'joint_2', 'joint_3', 'joint_4', 'joint_5', 'joint_6', 'keyframe'
    ])

    for frame in frames:
        writer.writerow([
            frame.timestamp,
            frame.joint_1,
            frame.joint_2,
            frame.joint_3,
            frame.joint_4,
            frame.joint_5,
            frame.joint_6,
            keyframe_dict.get(frame.timestamp, '')
        ])

    output.seek(0)
    filename = f"{recording.name.replace(' ', '_')}_{recording.id}.csv"
    
    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename={filename}"}
    )


@app.delete("/api/recordings/{recording_id}")
def delete_recording(recording_id: int, db: Session = Depends(get_db)):
    recording = db.query(Recording).filter(Recording.id == recording_id).first()
    if not recording:
        raise HTTPException(status_code=404, detail="Recording not found")
    db.delete(recording)
    db.commit()
    return {"message": "Recording deleted successfully"}


@app.get("/api/health")
async def health_check():
    return {"status": "healthy", "timestamp": datetime.utcnow().isoformat()}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
