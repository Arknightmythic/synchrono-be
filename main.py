from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from upload.route import router as upload_router 
from history.route import router as history_router 
from synchronization.route import router as sync_router 
from contextlib import asynccontextmanager
from util.database import database

@asynccontextmanager
async def lifespan(app: FastAPI):
    
    await database.connect()
    print("Database connected")
    yield
    
    await database.disconnect()
    print("Database disconnected")

app = FastAPI(lifespan=lifespan)


app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173", "http://103.67.43.194:5173"],
    allow_credentials=False, 
    allow_methods=["*"],
    allow_headers=["*"],
)


app.include_router(upload_router)
app.include_router(history_router)
app.include_router(sync_router)

@app.get("/")
def read_root():
    return {"message": "Hello from root!"}
