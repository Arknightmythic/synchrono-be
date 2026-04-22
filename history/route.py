# history/route.py  (versi fix)

from fastapi import APIRouter, Query
from history.handler import getHistoryHandler, downloadDataHandler

router = APIRouter(prefix="/history", tags=["History"])


@router.get("/")
async def getHistory():
    """Get list of completed sync history"""
    return await getHistoryHandler()


@router.get("/download")
async def downloadData(
    match_type: str = Query(..., description="'match' or 'unmatch'"),
    metadata_id: str = Query(..., description="ID metadata yang ingin di-download"),
    file_format: str = Query("csv", description="Format file: 'csv' atau 'xlsx'"),
):
    """Download matched/unmatched data as CSV or XLSX"""
    return await downloadDataHandler(match_type, int(metadata_id), file_format)