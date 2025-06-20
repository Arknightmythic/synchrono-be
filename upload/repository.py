from sqlalchemy import select, insert, update
from typing import List, Dict, Any, Optional
from util.database import database
from .model import metadata_table, institution_table 
from datetime import datetime

async def insert_metadata(institution_name: str, file_name: str) -> int:
    """Insert metadata and return the inserted ID"""
    query = insert(metadata_table).values(
        institution_name=institution_name,
        file_name=file_name,
        status_proses="PROCESSING"
    ).returning(metadata_table.c.id)
    
    result = await database.fetch_one(query)
    return result["id"]

async def update_metadata_grading(metadata_id: int, grade: str, total_records: int, status_grading: str = "COMPLETED"):
    """Update metadata with grading results"""
    query = update(metadata_table).where(
        metadata_table.c.id == metadata_id
    ).values(
        grade=grade,
        total_records=total_records,
        status_grading=status_grading,
        status_proses="COMPLETED"
    )
    
    await database.execute(query)

async def insert_institution_batch(rows_data: List[Dict[str, Any]], metadata_id: int, institution_name: str) -> int:
    """Batch insert institution data using SQLAlchemy models"""
    if not rows_data:
        return 0

    column_mapping = {
        'nama': 'nama_lengkap',
        'nama_lengkap': 'nama_lengkap',
        'tempat_lahir': 'tempat_lahir',
        'tanggal_lahir': 'tanggal_lahir',
        'jenis_kelamin': 'jenis_kelamin',
        'nama_ibu': 'nama_ibu',
        'nik': 'nik',
        'provinsi': 'provinsi',
        'kabupaten': 'kabupaten',
        'kecamatan': 'kecamatan',
        'kelurahan': 'kelurahan',
        'status_hidup': 'status_kematian',
        'status_kematian': 'status_kematian'
    }

    # Prepare batch data for insertion
    batch_data = []
    for row in rows_data:
        try:
            mapped_row = {
                'nama_institusi': institution_name,
                'metadata_id': metadata_id,
                'nik': _get_mapped_value(row, 'nik', column_mapping),
                'nama_lengkap': _get_mapped_value(row, 'nama', column_mapping) or _get_mapped_value(row, 'nama_lengkap', column_mapping),
                'tempat_lahir': _get_mapped_value(row, 'tempat_lahir', column_mapping),
                'tanggal_lahir': _format_date_for_db(_get_mapped_value(row, 'tanggal_lahir', column_mapping)),
                'jenis_kelamin': _normalize_gender(_get_mapped_value(row, 'jenis_kelamin', column_mapping)),
                'nama_ibu': _get_mapped_value(row, 'nama_ibu', column_mapping),
                'status_kematian': _normalize_status(_get_mapped_value(row, 'status_hidup', column_mapping) or _get_mapped_value(row, 'status_kematian', column_mapping)),
                'provinsi': _get_mapped_value(row, 'provinsi', column_mapping),
                'kabupaten': _get_mapped_value(row, 'kabupaten', column_mapping),
                'kecamatan': _get_mapped_value(row, 'kecamatan', column_mapping),
                'kelurahan': _get_mapped_value(row, 'kelurahan', column_mapping),
                'status_code': 'INSERTED',
                'status_type': 'NEW'
            }
            batch_data.append(mapped_row)
        except Exception as e:
            print(f"Error preparing row for batch insert: {str(e)}")
            continue

    if not batch_data:
        return 0

    try:
        # Use bulk insert for better performance
        query = insert(institution_table)
        await database.execute_many(query, batch_data)
        return len(batch_data)
    except Exception as e:
        print(f"Error in batch insert: {str(e)}")
        # Fallback to individual inserts
        inserted_count = 0
        for row_data in batch_data:
            try:
                await database.execute(query, row_data)
                inserted_count += 1
            except Exception as row_error:
                print(f"Error inserting individual row: {str(row_error)}")
                continue
        return inserted_count

async def insert_institution_row(row_data: Dict[str, Any], metadata_id: int, institution_name: str) -> int:
    """Insert single institution row using SQLAlchemy model"""
    column_mapping = {
        'nama': 'nama_lengkap',
        'nama_lengkap': 'nama_lengkap',
        'tempat_lahir': 'tempat_lahir',
        'tanggal_lahir': 'tanggal_lahir',
        'jenis_kelamin': 'jenis_kelamin',
        'nama_ibu': 'nama_ibu',
        'nik': 'nik',
        'provinsi': 'provinsi',
        'kabupaten': 'kabupaten',
        'kecamatan': 'kecamatan',
        'kelurahan': 'kelurahan',
        'status_hidup': 'status_kematian',
        'status_kematian': 'status_kematian'
    }

    query = insert(institution_table).values(
        nama_institusi=institution_name,
        metadata_id=metadata_id,
        nik=_get_mapped_value(row_data, 'nik', column_mapping),
        nama_lengkap=_get_mapped_value(row_data, 'nama', column_mapping) or _get_mapped_value(row_data, 'nama_lengkap', column_mapping),
        tempat_lahir=_get_mapped_value(row_data, 'tempat_lahir', column_mapping),
        tanggal_lahir=_format_date_for_db(_get_mapped_value(row_data, 'tanggal_lahir', column_mapping)),
        jenis_kelamin=_normalize_gender(_get_mapped_value(row_data, 'jenis_kelamin', column_mapping)),
        nama_ibu=_get_mapped_value(row_data, 'nama_ibu', column_mapping),
        status_kematian=_normalize_status(_get_mapped_value(row_data, 'status_hidup', column_mapping) or _get_mapped_value(row_data, 'status_kematian', column_mapping)),
        provinsi=_get_mapped_value(row_data, 'provinsi', column_mapping),
        kabupaten=_get_mapped_value(row_data, 'kabupaten', column_mapping),
        kecamatan=_get_mapped_value(row_data, 'kecamatan', column_mapping),
        kelurahan=_get_mapped_value(row_data, 'kelurahan', column_mapping),
        status_code='INSERTED',
        status_type='NEW'
    ).returning(institution_table.c.id)

    result = await database.fetch_one(query)
    return result["id"]

async def get_metadata_by_id(metadata_id: int) -> Optional[Dict[str, Any]]:
    """Get metadata by ID"""
    query = select(metadata_table).where(metadata_table.c.id == metadata_id)
    result = await database.fetch_one(query)
    return dict(result) if result else None

async def get_institution_data_by_metadata(metadata_id: int, limit: int = 100, offset: int = 0) -> List[Dict[str, Any]]:
    """Get institution data by metadata ID with pagination"""
    query = select(institution_table).where(
        institution_table.c.metadata_id == metadata_id
    ).limit(limit).offset(offset)
    
    results = await database.fetch_all(query)
    return [dict(row) for row in results]

async def count_institution_data_by_metadata(metadata_id: int) -> int:
    """Count institution records by metadata ID"""
    from sqlalchemy import func
    query = select(func.count(institution_table.c.id)).where(
        institution_table.c.metadata_id == metadata_id
    )
    result = await database.fetch_one(query)
    return result[0] if result else 0

def _get_mapped_value(row_data: Dict[str, Any], excel_column: str, column_mapping: Dict[str, str]) -> Optional[Any]:
    """Get mapped value from row data with case-insensitive matching"""
    if excel_column in row_data:
        value = row_data[excel_column]
        return value if value is not None and str(value).strip() != '' else None

    for key in row_data.keys():
        if key.lower() == excel_column.lower():
            value = row_data[key]
            return value if value is not None and str(value).strip() != '' else None

    return None

def _format_date_for_db(date_value: Any) -> Optional[Any]:
    """Format date value for database storage - returns date object for Date columns"""
    if date_value is None:
        return None

    from datetime import datetime, date
    import pandas as pd
    
    try:
        # Handle pandas Timestamp
        if hasattr(date_value, 'to_pydatetime'):
            return date_value.to_pydatetime().date()
        
        # Handle pandas NaT (Not a Time)
        if pd.isna(date_value):
            return None
            
        if isinstance(date_value, date):
            return date_value

        if isinstance(date_value, datetime):
            return date_value.date()

        if isinstance(date_value, str):
            date_str = date_value.strip()
            if not date_str:
                return None

            date_formats = ["%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y", "%Y/%m/%d", "%m/%d/%Y"]
            for fmt in date_formats:
                try:
                    parsed_date = datetime.strptime(date_str, fmt)
                    return parsed_date.date()  # Return date object, not string
                except ValueError:
                    continue
        
        # Handle numeric values (Excel sometimes stores dates as numbers)
        if isinstance(date_value, (int, float)):
            try:
                # Excel date serial number (days since 1900-01-01)
                from datetime import date, timedelta
                excel_epoch = date(1900, 1, 1)
                # Excel has a bug where it thinks 1900 is a leap year, so subtract 2 days
                return excel_epoch + timedelta(days=int(date_value) - 2)
            except (ValueError, OverflowError):
                pass

        return None
    except Exception as e:
        print(f"Error formatting date {date_value}: {str(e)}")
        return None


def _normalize_gender(gender_value: Any) -> Optional[str]:
    """Normalize gender values"""
    if gender_value is None:
        return None

    gender_str = str(gender_value).strip().upper()

    if gender_str in ['L', 'LAKI-LAKI', 'MALE', '1', 'LAKI', 'M']:
        return 'L'
    elif gender_str in ['P', 'PEREMPUAN', 'FEMALE', '2', 'WANITA', 'F']:
        return 'P'

    return gender_str if gender_str else None

def _normalize_status(status_value: Any) -> Optional[str]:
    """Normalize status values"""
    if status_value is None:
        return None

    status_str = str(status_value).strip().upper()

    if status_str in ['HIDUP', 'ALIVE', '1', 'LIVING']:
        return 'HIDUP'
    elif status_str in ['MATI', 'MENINGGAL', 'DEAD', '0', 'DECEASED']:
        return 'MENINGGAL'

    return status_str if status_str else None