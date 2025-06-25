from fastapi import APIRouter, Form, UploadFile, File, HTTPException, Request
from fastapi.responses import JSONResponse
from history.handler import getHistoryHandler, downloadDataHandler
from pathlib import Path
import json

router = APIRouter(prefix="/history", tags=["History"])

@router.get("/")
async def getHistory():
    """Get list of uploaded files with metadata"""
    return await getHistoryHandler()

@router.post("/")
async def downloadData(request: Request):
    """Download filtered data as CSV or XLSX"""
    body = await request.json()  
    return await downloadDataHandler(body)
