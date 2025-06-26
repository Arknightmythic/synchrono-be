from sqlalchemy import select, or_, null, and_
from upload.model import metadata_table, institution_table, master_table, pivot_table
from util.database import database

async def get_all_metadata() -> list:
    """Select metadata records where status_process is filled (not null and not empty)"""
    query = select(metadata_table).where(
        and_(
            metadata_table.c.status_proses != None,
            metadata_table.c.status_proses != "",
        )
    )

    result = await database.fetch_all(query)
    return result

async def get_institution_by_metadata_id(metadata_id: int) -> list:
    """Get all institution data by metadata_id where status_code is null or empty"""
    query = select(institution_table).where(
        and_(
            institution_table.c.metadata_id == metadata_id,
            or_(
                institution_table.c.status_code == None,
                institution_table.c.status_code == ""
            )
        )
    )
    
    result = await database.fetch_all(query)
    return result

async def get_pivot_by_institution_ids(institution_ids: list) -> list:
    """Get pivot data by institution IDs"""
    query = select(pivot_table).where(
        pivot_table.c.institution_id.in_(institution_ids)
    )
    
    result = await database.fetch_all(query)
    return result

async def get_master_by_niks(niks: list) -> list:
    """Get master data by NIKs"""
    query = select(master_table).where(
        master_table.c.nik.in_(niks)
    )
    
    result = await database.fetch_all(query)
    return result

async def get_all_institution_data() -> list:
    """Get all institution data for PySpark processing"""
    query = select(institution_table)
    result = await database.fetch_all(query)
    return result

async def get_all_pivot_data() -> list:
    """Get all pivot data for PySpark processing"""
    query = select(pivot_table)
    result = await database.fetch_all(query)
    return result

async def get_all_master_data() -> list:
    """Get all master data for PySpark processing"""
    query = select(master_table)
    result = await database.fetch_all(query)
    return result