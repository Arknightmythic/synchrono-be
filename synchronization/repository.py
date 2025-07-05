from sqlalchemy import select, or_, null, and_, update, delete, text, cast, String, Integer
from upload.model import metadata_table, institution_table, master_table, pivot_table
from util.database import database
from typing import List, Dict, Any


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

async def get_all_metadata_dashboard() -> list:
    """Select metadata records where status_process is filled (not null and not empty)"""
    query = select(metadata_table)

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

from sqlalchemy import or_

async def get_institutions_by_metadata_and_null_status(metadata_id: int):
    query = select(institution_table).where(
        and_(
            institution_table.c.metadata_id == metadata_id,
            or_(
                institution_table.c.status_code.is_(None),
                institution_table.c.status_code == ""
            )
        )
    )
    return await database.fetch_all(query)

async def get_pivot_for_similiarity(institution_id: int):
    pivot_query = select(pivot_table).where(
            pivot_table.c.institution_id == institution_id
        )
    
    pivot_rows = await database.fetch_all(pivot_query)

    return pivot_rows

async def find_master_by_nik(nik: str):
    master_query = select(master_table).where(master_table.c.nik == nik)
    master_data = await database.fetch_one(master_query)

    return master_data


# Get master data by NIK
async def get_master_by_nik(nik: str):
    query = select(master_table).where(master_table.c.nik == nik)
    return await database.fetch_one(query)

# Update institution with master data
async def update_institution_from_master(institution_id: int, master_data: dict):
    temp_nama = ""
    if master_data.get("nama") == None or master_data.get("nama") == "":
        temp_nama = master_data.get("nama_lengkap")
    else:
        temp_nama = master_data.get("nama")

    update_data = {
        "nik": master_data.get("nik"),
        "nama_lengkap": temp_nama,
        "tempat_lahir": master_data.get("tempat_lahir"),
        "tanggal_lahir": master_data.get("tanggal_lahir"),
        "jenis_kelamin": master_data.get("jenis_kelamin"),
        "nama_ibu": master_data.get("nama_ibu"),
        "status_kematian": master_data.get("status_kematian"),
        "provinsi": master_data.get("provinsi"),
        "kabupaten": master_data.get("kabupaten"),
        "kecamatan": master_data.get("kecamatan"),
        "kelurahan": master_data.get("kelurahan"),
        "status_code": "2",
        "status_type": "Manual Match"
    }
    
    query = update(institution_table).where(institution_table.c.id == institution_id).values(**update_data)
    await database.execute(query)
    
    
async def update_institution_mark_as_done(institution_id: int):
    update_data = {
        "status_code": "4",
        "status_type": "Manual Unmatch"
    }
    query = update(institution_table).where(institution_table.c.id == institution_id).values(**update_data)
    await database.execute(query)

async def update_metadata_mark_as_done(metadata_id: int):
    update_data = {
        "status_proses": "Completed",
    }
    query = update(metadata_table).where(metadata_table.c.id == metadata_id).values(**update_data)
    await database.execute(query)

# Update institution to unmatch
async def update_institution_unmatch(institution_id: int):
    query = update(institution_table).where(institution_table.c.id == institution_id).values(
        status_code="4",
        status_type="Manual Unmatch"
    )
    await database.execute(query)

# Mark pivot as match
async def update_pivot_match(nik: str, institution_id: int):
    # Update is_match to True
    query = update(pivot_table).where(
        and_(
            pivot_table.c.nik == nik,
            pivot_table.c.institution_id == institution_id
        )
    ).values(is_match=True)
    await database.execute(query)

    # Delete other entries with same nik & institution_id and is_match IS NULL
    query = delete(pivot_table).where(
        and_(
            pivot_table.c.nik == nik,
            pivot_table.c.institution_id == institution_id,
            pivot_table.c.is_match.is_(None)
        )
    )
    await database.execute(query)

# Delete all pivot entries for unmatch
async def delete_pivot_entries(nik: str, institution_id: int):
    query = delete(pivot_table).where(
        and_(
            pivot_table.c.nik == nik,
            pivot_table.c.institution_id == institution_id
        )
    )
    await database.execute(query)

# Delete all pivot entries for unmatch
async def delete_pivot_entries_mark_as_done(institution_id: int):
    query = delete(pivot_table).where(
        pivot_table.c.institution_id == institution_id
    )
    await database.execute(query)


async def find_metadata_by_id(metadata_id: int):
    query = select(metadata_table).where(metadata_table.c.id == metadata_id)
    return await database.fetch_one(query)


async def select_top_ten_grade(metadata_id: int, status_code: int):
    query = select(institution_table).where(
        and_(
            institution_table.c.metadata_id == metadata_id,
            institution_table.c.status_code == str(status_code)
        )
    ).limit(10)

    return await database.fetch_all(query)

async def get_top_institutions_with_pivot(
    metadata_id: int, 
    limit: int = 10
) -> List[Dict[str, Any]]:
    """
    Get top institutions with highest match scores from pivot table
    
    Args:
        metadata_id: Specific metadata_id to filter
        limit: Number of records to return (default: 10)
        
    Returns:
        List of dictionaries containing institution and pivot data
    """
    query = select(
        institution_table.c.id.label('institution_id'),
        institution_table.c.nama_institusi,
        institution_table.c.nik,
        institution_table.c.nama_lengkap,
        institution_table.c.tempat_lahir,
        institution_table.c.tanggal_lahir,
        institution_table.c.jenis_kelamin,
        institution_table.c.nama_ibu,
        institution_table.c.status_kematian,
        institution_table.c.provinsi,
        institution_table.c.kabupaten,
        institution_table.c.kecamatan,
        institution_table.c.kelurahan,
        institution_table.c.match_score.label('institution_match_score'),
        institution_table.c.status_code,
        institution_table.c.status_type,
        institution_table.c.inserted_date,
        institution_table.c.last_update,
        institution_table.c.metadata_id.label('institution_metadata_id'),
        pivot_table.c.id.label('pivot_id'),
        pivot_table.c.institution_id.label('pivot_institution_id'),
        pivot_table.c.match_score.label('pivot_match_score'),
        pivot_table.c.is_match,
        pivot_table.c.metadata_id.label('pivot_metadata_id'),
        pivot_table.c.reason
    ).select_from(
        institution_table.join(
            pivot_table, 
            institution_table.c.id == pivot_table.c.institution_id
        )
    ).where(
        and_(
            institution_table.c.metadata_id == metadata_id,
            institution_table.c.status_code == '2'  
        )
    ).order_by(
        pivot_table.c.match_score.desc()
    ).limit(limit)
    
    return await database.fetch_all(query)



async def get_pivot_institution_master(metadata_id: int) -> List[Dict[str, Any]]:
    """
    Return every column from `pivot` plus the requested fields from
    `institution` and `master`, for a single `metadata_id`.
    """
    query = (
        select(
            # All columns from pivot_table (no prefix needed as they're the base)
            pivot_table.c.id.label("pivot_id"),
            pivot_table.c.institution_id.label("pivot_institution_id"),
            pivot_table.c.nik.label("pivot_nik"),
            pivot_table.c.match_score.label("pivot_match_score"),
            pivot_table.c.is_match.label("pivot_is_match"),
            pivot_table.c.metadata_id.label("pivot_metadata_id"),
            pivot_table.c.reason.label("pivot_reason"),
            
            # All columns from institution_table with "institution_" prefix
            institution_table.c.id.label("institution_id"),
            institution_table.c.nama_institusi.label("institution_nama_institusi"),
            institution_table.c.nik.label("institution_nik"),
            institution_table.c.nama_lengkap.label("institution_nama_lengkap"),
            institution_table.c.tempat_lahir.label("institution_tempat_lahir"),
            institution_table.c.tanggal_lahir.label("institution_tanggal_lahir"),
            institution_table.c.jenis_kelamin.label("institution_jenis_kelamin"),
            institution_table.c.nama_ibu.label("institution_nama_ibu"),
            institution_table.c.status_kematian.label("institution_status_kematian"),
            institution_table.c.provinsi.label("institution_provinsi"),
            institution_table.c.kabupaten.label("institution_kabupaten"),
            institution_table.c.kecamatan.label("institution_kecamatan"),
            institution_table.c.kelurahan.label("institution_kelurahan"),
            institution_table.c.match_score.label("institution_match_score"),
            institution_table.c.status_code.label("institution_status_code"),
            institution_table.c.status_type.label("institution_status_type"),
            institution_table.c.inserted_date.label("institution_inserted_date"),
            institution_table.c.last_update.label("institution_last_update"),
            institution_table.c.metadata_id.label("institution_metadata_id"),
            
            # All columns from master_table with "master_" prefix
            master_table.c.id.label("master_id"),
            master_table.c.nama.label("master_nama"),
            master_table.c.nik.label("master_nik"),
            master_table.c.nama_lengkap.label("master_nama_lengkap"),
            master_table.c.tempat_lahir.label("master_tempat_lahir"),
            master_table.c.tanggal_lahir.label("master_tanggal_lahir"),
            master_table.c.jenis_kelamin.label("master_jenis_kelamin"),
            master_table.c.nama_ibu.label("master_nama_ibu"),
            master_table.c.status_kematian.label("master_status_kematian"),
            master_table.c.provinsi.label("master_provinsi"),
            master_table.c.kabupaten.label("master_kabupaten"),
            master_table.c.kecamatan.label("master_kecamatan"),
            master_table.c.kelurahan.label("master_kelurahan"),
        )
        .select_from(
            pivot_table.join(
                institution_table,
                cast(pivot_table.c.institution_id, Integer) == institution_table.c.id,
            ).join(
                master_table,
                pivot_table.c.nik == master_table.c.nik,
            )
        )
        .where(pivot_table.c.metadata_id == metadata_id)
    )

    rows = await database.fetch_all(query)
    return [dict(row) for row in rows]



