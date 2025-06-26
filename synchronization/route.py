from fastapi import APIRouter, Form, UploadFile, File, HTTPException
from fastapi.responses import JSONResponse
from synchronization.handler import getMetadataHandler, getInstitutionDetailHandler
from pathlib import Path
import json

router = APIRouter(prefix="/sync", tags=["Upload"])

@router.get("/")
async def getMetaData():
    """Get list of uploaded files with metadata"""
    return await getMetadataHandler()

@router.post("/matching")
async def matchRoute():
    """Get list of uploaded files with metadata"""
    return await getMetadataHandler()

@router.get("/institution-detail/{metadata_id}")
async def getInstitutionDetail(metadata_id: int):
    """Get institution detail with similar data from master based on metadata_id"""
    try:
        return await getInstitutionDetailHandler(metadata_id)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))