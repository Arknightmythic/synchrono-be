from .repository import getFilteredHistory, downloadData, get_metadata_by_id
from fastapi import Request, Response, HTTPException
from fastapi.responses import StreamingResponse
from util.response import successResponse
import io

async def getHistoryHandler():
    result = getFilteredHistory("4")
    return successResponse(result)


async def downloadDataHandler(req: dict):
    match_type = req.get("match_type")
    metadata_id = req.get("metadata_id")
    file_format = req.get("format", "csv").lower()

    res = await get_metadata_by_id(metadata_id=metadata_id)
    grade = res['grade']
    
    if not match_type or not metadata_id:
        raise HTTPException(status_code=400, detail="match_type and metadata_id are required")
    
    if file_format not in ["csv", "xlsx"]:
        raise HTTPException(status_code=400, detail="format must be 'csv' or 'xlsx'")

    try:
        # Pass the grade to the downloadData function
        file_data, filename, media_type = downloadData(match_type, metadata_id, file_format, grade)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error generating file: {str(e)}")

    # Return as blob with proper headers for automatic download
    return Response(
        content=file_data,
        media_type="application/octet-stream",  # Forces download
        headers={
            "Content-Disposition": f"attachment; filename=\"{filename}\"",
            "Content-Type": media_type,
            "Content-Length": str(len(file_data)),
            "Cache-Control": "no-cache, no-store, must-revalidate",
            "Pragma": "no-cache",
            "Expires": "0"
        }
    )

