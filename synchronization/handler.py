from util.response import successResponse
from .repository import get_all_metadata
from .spark_service import process_institution_matching


async def getMetadataHandler():
    res = await get_all_metadata()
    return successResponse(res)


async def getInstitutionDetailHandler(metadata_id: int):
    """
    Handler to get institution detail with similar data from master
    """
    try:
        # Get institution data, pivot data, and master data using PySpark
        result = await process_institution_matching(metadata_id)
        return successResponse(result)
    except Exception as e:
        raise Exception(f"Error processing institution detail: {str(e)}")
