from util.response import successResponse
from .repository import get_all_metadata, get_institutions_by_metadata_and_null_status, get_pivot_for_similiarity, find_master_by_nik, get_top_institutions_with_pivot
from .spark_service import process_institution_matching
from .repository import (
    get_master_by_nik,
    update_institution_from_master,
    update_institution_unmatch,
    update_pivot_match,
    delete_pivot_entries,
    delete_pivot_entries_mark_as_done,
    update_institution_mark_as_done,
    find_metadata_by_id,
    select_top_ten_grade,
    update_metadata_mark_as_done,
    get_all_metadata_dashboard,
    get_pivot_institution_master
)
from fastapi import HTTPException


async def getMetadataHandler():
    res = await get_all_metadata()
    return successResponse(res)

async def getMetadataDashboardHandler():
    res = await get_all_metadata_dashboard()
    return successResponse(res)


async def getInstitutionDetailHandler(metadata_id: int):
    """
    Handler to get institution detail with similar data from master
    """
    try:
        # Get institution data, pivot data, and master data using PySpark
        institutions = await get_pivot_institution_master(metadata_id)
        # result = []

        # for institution in institutions:
        #     institution_id = int(institution["id"])
            
        #     pivot_rows = await get_pivot_for_similiarity(institution_id)

        #     similiarity_data = []

        #     for pivot_row in pivot_rows:
        #         nik = pivot_row["nik"]
        #         reason = pivot_row["reason"]

        #         master_data = await find_master_by_nik(nik)

        #         if master_data:
        #             # Add reason to master data dict
        #             master_with_reason = dict(master_data)
        #             master_with_reason["reason"] = reason
        #             similiarity_data.append(master_with_reason)

        #     # Step 4: Combine institution data with similiarity_data
        #     institution_dict = dict(institution)
        #     institution_dict["similiarity_data"] = similiarity_data

        #     result.append(institution_dict)


        return successResponse(institutions)
    except Exception as e:
        raise Exception(f"Error processing institution detail: {str(e)}")
    

async def markAsDoneHandler(metadata_id: int):
    """
    Handler to get institution detail with similar data from master
    """
    try:
        # Get institution data, pivot data, and master data using PySpark
        institutions = await get_institutions_by_metadata_and_null_status(metadata_id)

        for institution in institutions:
            institution_id = int(institution["id"])
            
            await delete_pivot_entries_mark_as_done(institution_id)
            await update_institution_mark_as_done(institution_id)
            
        await update_metadata_mark_as_done(metadata_id)
        return successResponse()
    except Exception as e:
        raise Exception(f"Error processing institution detail: {str(e)}")

async def match_institution(match_type: str, nik: str, institution_id: int):
    if match_type == "match":
        master_data = await get_master_by_nik(nik)
        if not master_data:
            raise HTTPException(status_code=404, detail="Master data not found")

        # 1. Update institution with master data
        await update_institution_from_master(int(institution_id), dict(master_data))

        # 2. Mark pivot as matched and clean up others
        await update_pivot_match(nik, int(institution_id))
    else:
        # 1. Update institution as unmatched
        await update_institution_unmatch(int(institution_id))

        # 2. Delete all pivot rows with same nik & institution_id
        await delete_pivot_entries(nik, int(institution_id))

    return {"message": f"Institution ${match_type} successfully", "institution_id": institution_id}


async def previewHandler(metadata_id: int):
    res = await find_metadata_by_id(metadata_id)
    if res['grade'] == "A" or res['grade'] == 'a':
        res_match_raw = await select_top_ten_grade(metadata_id, 1)
        res_unmatch_raw = await select_top_ten_grade(metadata_id, 3)
        
        res_match = []
        res_unmatch = []

        if res_match != None:
            for match in res_match_raw:
                temp = {}
                temp['institution'] = match
                match_master = await find_master_by_nik(match['nik'])
                temp['master'] = match_master
                res_match.append(temp)

        if res_unmatch != None:
            for unmatch in res_unmatch_raw:
                temp = {}
                temp['institution'] = unmatch
                res_unmatch.append(temp)
        
        response = {
            "match": res_match,
            "unmatch": res_unmatch
        }

        return successResponse(response)
    else:
        res_match_raw = await get_top_institutions_with_pivot(metadata_id, 10)
        res_unmatch_raw = await select_top_ten_grade(metadata_id, 3)

        res_match = []
        if res_match_raw != None:
            for match in res_match_raw:
                temp = {}
                temp['institution'] = match
                
                # If find_master_by_nik is async, use await
                match_master = await find_master_by_nik(match['nik'])  
                temp['master'] = match_master
                res_match.append(temp)

        res_unmatch = []
        if res_unmatch_raw != None:
            for unmatch in res_unmatch_raw:
                temp = {}
                temp['institution'] = unmatch
                res_unmatch.append(temp)

        response = {
            "match": res_match,
            "unmatch": res_unmatch
        }

        return successResponse(response)

