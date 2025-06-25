from sqlalchemy import select, or_, null, and_
from upload.model import metadata_table, institution_table 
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