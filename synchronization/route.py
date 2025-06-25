from fastapi import APIRouter, Form, UploadFile, File, HTTPException
from fastapi.responses import JSONResponse
from synchronization.handler import getMetadataHandler
from pathlib import Path
import json

router = APIRouter(prefix="/sync", tags=["Upload"])

@router.get("/")
async def getMetaData():
    """Get list of uploaded files with metadata"""
    return await getMetadataHandler()