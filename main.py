from fastapi import FastAPI
from upload.route import router as upload_router 
from contextlib import asynccontextmanager
from util.database import database

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    await database.connect()
    print("Database connected")
    yield
    # Shutdown
    await database.disconnect()
    print("Database disconnected")

app = FastAPI(lifespan=lifespan)

app.include_router(upload_router)


@app.get("/")
def read_root():
    return {"message": "Hello from root!"}
