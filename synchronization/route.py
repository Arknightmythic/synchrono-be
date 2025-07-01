from fastapi import APIRouter, Form, UploadFile, File, HTTPException
from fastapi.responses import JSONResponse
from synchronization.handler import getMetadataHandler, getInstitutionDetailHandler, match_institution, markAsDoneHandler, previewHandler, getMetadataDashboardHandler
from pathlib import Path
import json
from .dto.match_dto import MatchProcessDTO

router = APIRouter(prefix="/sync", tags=["Upload"])

@router.get("/")
async def getMetaData():
    """Get list of uploaded files with metadata"""
    return await getMetadataHandler()

@router.get("/dashboard")
async def getMetaData():
    """Get list of uploaded files with metadata"""
    return await getMetadataDashboardHandler()

@router.post("/matching")
async def matchRoute(req: MatchProcessDTO):
    """Get list of uploaded files with metadata"""
    print(req)
    return await match_institution(req.match_type, req.nik, req.institution_id)

@router.post("/mark-as-done/{metadata_id}")
async def matchRoute(metadata_id: int):
    """Get list of uploaded files with metadata"""
    return await markAsDoneHandler(metadata_id)

@router.get("/institution-detail/{metadata_id}")
async def getInstitutionDetail(metadata_id: int):
    """Get institution detail with similar data from master based on metadata_id"""
    try:
        return await getInstitutionDetailHandler(metadata_id)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    

@router.get("/preview/{metadata_id}")
async def preview(metadata_id: int):
    """Get institution detail with similar data from master based on metadata_id"""
    try:
        return await previewHandler(metadata_id)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))