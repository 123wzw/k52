from sqlalchemy import create_engine, Column, Integer, String, Float, DateTime, ForeignKey, Text
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, relationship
from datetime import datetime

SQLALCHEMY_DATABASE_URL = "sqlite:///./robot_control.db"

engine = create_engine(
    SQLALCHEMY_DATABASE_URL, connect_args={"check_same_thread": False}
)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)

Base = declarative_base()


class Recording(Base):
    __tablename__ = "recordings"

    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, index=True)
    description = Column(String, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    duration = Column(Float, default=0.0)

    frames = relationship("Frame", back_populates="recording", cascade="all, delete-orphan")
    keyframes = relationship("Keyframe", back_populates="recording", cascade="all, delete-orphan")


class Frame(Base):
    __tablename__ = "frames"

    id = Column(Integer, primary_key=True, index=True)
    recording_id = Column(Integer, ForeignKey("recordings.id"))
    timestamp = Column(Float)
    joint_1 = Column(Float)
    joint_2 = Column(Float)
    joint_3 = Column(Float)
    joint_4 = Column(Float)
    joint_5 = Column(Float)
    joint_6 = Column(Float)

    recording = relationship("Recording", back_populates="frames")


class Keyframe(Base):
    __tablename__ = "keyframes"

    id = Column(Integer, primary_key=True, index=True)
    recording_id = Column(Integer, ForeignKey("recordings.id"))
    timestamp = Column(Float)
    name = Column(String)
    description = Column(String, nullable=True)
    joint_1 = Column(Float)
    joint_2 = Column(Float)
    joint_3 = Column(Float)
    joint_4 = Column(Float)
    joint_5 = Column(Float)
    joint_6 = Column(Float)

    recording = relationship("Recording", back_populates="keyframes")


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def init_db():
    Base.metadata.create_all(bind=engine)
