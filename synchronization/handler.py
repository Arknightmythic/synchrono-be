from util.response import successResponse
from .repository import get_all_metadata

async def getMetadataHandler():
    res = await get_all_metadata()
    return successResponse(res)