from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Depends, UploadFile, File, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from sqlalchemy import create_engine, Column, Integer, String
from sqlalchemy.orm import declarative_base, sessionmaker, Session
from datetime import datetime
from typing import Dict
import json
import os
import uuid
import shutil

os.makedirs("uploads", exist_ok=True)

DATABASE_URL = "sqlite:///./praan.db"
engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False})
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

class UserModel(Base):
    __tablename__ = "users"
    id = Column(Integer, primary_key=True, index=True)
    username = Column(String, unique=True, index=True)

class MessageModel(Base):
    __tablename__ = "messages"
    id = Column(Integer, primary_key=True, index=True)
    sender = Column(String, index=True)
    receiver = Column(String, index=True)
    msg_type = Column(String, default="text")
    content = Column(String)
    status = Column(String, default="sent")
    timestamp = Column(String)

Base.metadata.create_all(bind=engine)

app = FastAPI(title="Praan Chat API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.mount("/uploads", StaticFiles(directory="uploads"), name="uploads")

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

class ConnectionManager:
    def __init__(self):
        self.active_connections: Dict[str, WebSocket] = {}

    async def connect(self, user_id: str, websocket: WebSocket):
        await websocket.accept()
        self.active_connections[user_id] = websocket

    def disconnect(self, user_id: str):
        if user_id in self.active_connections:
            del self.active_connections[user_id]

    async def send_personal_message(self, message: dict, receiver_id: str):
        if receiver_id in self.active_connections:
            await self.active_connections[receiver_id].send_text(json.dumps(message))
            return True
        return False

manager = ConnectionManager()

@app.get("/")
def home():
    return {"app": "Praan Messaging", "status": "Running with Video Call & DB"}

@app.post("/upload")
async def upload_media(request: Request, file: UploadFile = File(...)):
    ext = file.filename.split(".")[-1]
    filename = f"{uuid.uuid4()}.{ext}"
    file_path = os.path.join("uploads", filename)
    with open(file_path, "wb") as buffer:
        shutil.copyfileobj(file.file, buffer)
    base_url = str(request.base_url).rstrip("/")
    return {"url": f"{base_url}/uploads/{filename}"}

@app.get("/users")
def get_users(db: Session = Depends(get_db)):
    users = db.query(UserModel).all()
    return [u.username for u in users]

@app.get("/messages/{user1}/{user2}")
def get_chat_history(user1: str, user2: str, db: Session = Depends(get_db)):
    msgs = db.query(MessageModel).filter(
        ((MessageModel.sender == user1) & (MessageModel.receiver == user2)) |
        ((MessageModel.sender == user2) & (MessageModel.receiver == user1))
    ).order_by(MessageModel.id.asc()).all()
    return [
        {
            "sender": m.sender,
            "to": m.receiver,
            "type": m.msg_type,
            "content": m.content,
            "status": m.status,
            "time": m.timestamp
        }
        for m in msgs
    ]

@app.websocket("/ws/{user_id}")
async def websocket_endpoint(websocket: WebSocket, user_id: str):
    await manager.connect(user_id, websocket)
    
    db = SessionLocal()
    if not db.query(UserModel).filter(UserModel.username == user_id).first():
        db.add(UserModel(username=user_id))
        db.commit()
    db.close()

    try:
        while True:
            data = await websocket.receive_text()
            message_data = json.loads(data)
            receiver_id = message_data.get("to")
            msg_type = message_data.get("type", "text")

            if msg_type in ["call-offer", "call-answer", "ice-candidate", "end-call"]:
                await manager.send_personal_message({
                    "from": user_id,
                    "type": msg_type,
                    "data": message_data.get("data")
                }, receiver_id)
                continue

            content = message_data.get("content")
            current_time = datetime.now().strftime("%I:%M %p")
            
            delivered = await manager.send_personal_message({
                "from": user_id,
                "type": msg_type,
                "content": content,
                "time": current_time
            }, receiver_id)
            
            status = "delivered" if delivered else "sent"

            db = SessionLocal()
            new_msg = MessageModel(
                sender=user_id,
                receiver=receiver_id,
                msg_type=msg_type,
                content=content,
                status=status,
                timestamp=current_time
            )
            db.add(new_msg)
            db.commit()
            db.close()
            
            await websocket.send_text(json.dumps({
                "status": status,
                "to": receiver_id,
                "type": msg_type,
                "content": content,
                "time": current_time
            }))
            
    except WebSocketDisconnect:
        manager.disconnect(user_id)
