from .repository import getFilteredHistory, downloadData, get_metadata_by_id, getCompletedMetadata, countInstitutionByStatusProses
from .repository import get_all_history_counts
from fastapi import Request, Response, HTTPException
from fastapi.responses import StreamingResponse
from util.response import successResponse
import io
import csv
from typing import AsyncGenerator

# async def getHistoryHandler():
#     completedMetadata = await getCompletedMetadata()

#     results = []
#     for metadata in completedMetadata:
#         metadata_id = metadata["id"]

#         auto_match_count = await countInstitutionByStatusProses(metadata_id, "1")
#         manual_match_count = await countInstitutionByStatusProses(metadata_id, "2")
#         auto_unmatch_count = await countInstitutionByStatusProses(metadata_id, "3")
#         manual_unmatch_count = await countInstitutionByStatusProses(metadata_id, "4")

#         results.append({
#             "metadata_id": metadata_id,
#             "institution_name": metadata["institution_name"],
#             "file_name": metadata["file_name"],
#             "grade": metadata["grade"],
#             "completed_date": metadata["inserted_date"],
#             "auto_match_count": auto_match_count,
#             "manual_match_count": manual_match_count,
#             "unmatch_count": int(auto_unmatch_count) + int(manual_unmatch_count),
#             "unmatch_percentage": ((int(auto_unmatch_count) + int(manual_unmatch_count)) / (int(auto_match_count) + int(manual_match_count) + int(manual_unmatch_count) + int(auto_unmatch_count))) * 100,
#         })

#     return successResponse(results)

async def getHistoryHandler():
    all_history_data = await get_all_history_counts()

    results = []
    for row in all_history_data:
        data = dict(row._mapping)
        
        auto_match_count = data.get('auto_match_count', 0)
        manual_match_count = data.get('manual_match_count', 0)
        auto_unmatch_count = data.get('auto_unmatch_count', 0)
        manual_unmatch_count = data.get('manual_unmatch_count', 0)

        unmatch_count = auto_unmatch_count + manual_unmatch_count
        total_count = auto_match_count + manual_match_count + unmatch_count
        
        unmatch_percentage = 0.0
        if total_count > 0:
            unmatch_percentage = (unmatch_count / total_count) * 100
        
        results.append({
            "metadata_id": data['metadata_id'],
            "institution_name": data['institution_name'],
            "file_name": data['file_name'],
            "grade": data['grade'],
            "completed_date": data['completed_date'],
            "auto_match_count": auto_match_count,
            "manual_match_count": manual_match_count,
            "unmatch_count": unmatch_count,
            "unmatch_percentage": unmatch_percentage,
        })

    return successResponse(results)


async def downloadDataHandler(match_type, metadata_id):
    res = await get_metadata_by_id(metadata_id=metadata_id)
    print(res)
    grade = res['grade']
    
    if not match_type or not metadata_id:
        raise HTTPException(status_code=400, detail="match_type and metadata_id are required")

    try:
        # Pass the grade to the downloadData function
        file_data, filename, media_type = await downloadData(match_type, metadata_id, "csv", grade)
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

