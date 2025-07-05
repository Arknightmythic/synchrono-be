from fastapi import APIRouter, Form, UploadFile, File, HTTPException, Request, Query
from fastapi.responses import JSONResponse
from history.handler import getHistoryHandler, downloadDataHandler
from pathlib import Path
import json

router = APIRouter(prefix="/history", tags=["History"])

@router.get("/")
async def getHistory():
    """Get list of uploaded files with metadata"""
    return await getHistoryHandler()

@router.get("/download")
async def downloadData(
    match_type: str = Query(None, description="Type of file to download (csv or xlsx)"),
    metadata_id: str = Query(None, description="Optional filter for data"),
):
    """Download filtered data as CSV or XLSX"""
    print(match_type, metadata_id)
    return await downloadDataHandler(match_type, int(metadata_id))
