from sqlalchemy import select, insert, update
from typing import List, Dict, Any, Optional
from util.database import database
from .model import metadata_table, institution_table, pivot_table, master_table
from sqlalchemy import select, and_, or_
from datetime import date, datetime
import re
from pyspark.sql.types import StringType, DateType
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

def get_spark_session_with_jdbc():
    """Initialize Spark Session with JDBC support for PostgreSQL"""
    # Download driver if needed
    driver_path = "postgresql-42.7.3.jar"
    
    return SparkSession.builder \
        .appName("DataGradingSystem") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.jars", driver_path) \
        .config("spark.driver.extraClassPath", driver_path) \
        .config("spark.executor.extraClassPath", driver_path) \
        .getOrCreate()


async def insert_metadata(institution_name: str, file_name: str) -> int:
    """Insert metadata and return the inserted ID"""
    query = insert(metadata_table).values(
        institution_name=institution_name,
        file_name=file_name,
    ).returning(metadata_table.c.id)
    
    result = await database.fetch_one(query)
    return result["id"]


async def get_all_metadata() -> list:
    """Select all metadata records"""
    query = select(metadata_table)
    
    result = await database.fetch_all(query)
    return result



def create_enhanced_comprehensive_date_parser():
    """
    Create an enhanced comprehensive date parsing UDF that handles multiple date formats
    with proper validation and error handling
    """
    
    def parse_date_enhanced(date_str):
        """
        Enhanced date parsing with comprehensive format support and validation
        """
        if date_str is None or str(date_str).strip() == '':
            return None
            
        original_date_str = str(date_str).strip()
        
        # Month name mappings
        month_names = {
            'jan': 1, 'january': 1,
            'feb': 2, 'february': 2, 
            'mar': 3, 'march': 3,
            'apr': 4, 'april': 4,
            'may': 5,
            'jun': 6, 'june': 6,
            'jul': 7, 'july': 7,
            'aug': 8, 'august': 8,
            'sep': 9, 'september': 9,
            'oct': 10, 'october': 10,
            'nov': 11, 'november': 11,
            'dec': 12, 'december': 12
        }
        
        def is_valid_date(year, month, day):
            """Check if the date components form a valid date"""
            try:
                year, month, day = int(year), int(month), int(day)
                if year < 1900 or year > 2100:
                    return False
                if month < 1 or month > 12:
                    return False
                if day < 1 or day > 31:
                    return False
                # Try to create the date to check validity
                date(year, month, day)
                return True
            except (ValueError, TypeError):
                return False
        
        def format_date(year, month, day):
            """Format date components into YYYY-MM-DD string"""
            try:
                year, month, day = int(year), int(month), int(day)
                return f"{year:04d}-{month:02d}-{day:02d}"
            except (ValueError, TypeError):
                return None
        
        def handle_two_digit_year(year_str):
            """Convert 2-digit year to 4-digit year"""
            try:
                year = int(year_str)
                if year <= 30:  # 00-30 -> 2000-2030
                    return 2000 + year
                else:  # 31-99 -> 1931-1999
                    return 1900 + year
            except ValueError:
                return None
        
        try:
            # Clean and normalize separators
            date_str = original_date_str.replace('/', '-').replace('.', '-')
            # Handle multiple spaces or mixed separators
            date_str = re.sub(r'[\s\-/\.]+', '-', date_str)
            # Remove extra dashes
            date_str = re.sub(r'-+', '-', date_str).strip('-')
            
            # Pattern 1: YYYY-MM-DD (ISO format)
            if re.match(r'^\d{4}-\d{1,2}-\d{1,2}$', date_str):
                parts = date_str.split('-')
                year, month, day = parts[0], parts[1], parts[2]
                if is_valid_date(year, month, day):
                    return format_date(year, month, day)
            
            # Pattern 2: DD-MM-YYYY or DD-MM-YY
            dd_mm_yyyy_pattern = re.match(r'^(\d{1,2})-(\d{1,2})-(\d{2,4})$', date_str)
            if dd_mm_yyyy_pattern:
                day, month, year = dd_mm_yyyy_pattern.groups()
                
                # Handle 2-digit years
                if len(year) == 2:
                    year = str(handle_two_digit_year(year))
                
                # Validate as DD-MM-YYYY first
                if is_valid_date(year, month, day):
                    return format_date(year, month, day)
                
                # If invalid, try MM-DD-YYYY (swap day and month)
                if is_valid_date(year, day, month):
                    return format_date(year, day, month)
            
            # Pattern 3: MM-DD-YYYY (US format) - only if day > 12
            mm_dd_yyyy_pattern = re.match(r'^(\d{1,2})-(\d{1,2})-(\d{4})$', date_str)
            if mm_dd_yyyy_pattern:
                first, second, year = mm_dd_yyyy_pattern.groups()
                
                # If first number > 12, it must be day, so format is DD-MM-YYYY
                if int(first) > 12:
                    day, month = first, second
                    if is_valid_date(year, month, day):
                        return format_date(year, month, day)
                
                # If second number > 12, it must be day, so format is MM-DD-YYYY
                elif int(second) > 12:
                    month, day = first, second
                    if is_valid_date(year, month, day):
                        return format_date(year, month, day)
                
                # If both <= 12, try DD-MM-YYYY first (European format preference)
                else:
                    # Try DD-MM-YYYY
                    if is_valid_date(year, second, first):
                        return format_date(year, second, first)
                    # Try MM-DD-YYYY
                    elif is_valid_date(year, first, second):
                        return format_date(year, first, second)
            
            # Pattern 4: DD-MMM-YYYY or DD-Month-YYYY
            month_pattern = re.match(r'^(\d{1,2})-([a-zA-Z]+)-(\d{2,4})$', date_str)
            if month_pattern:
                day, month_name, year = month_pattern.groups()
                
                # Handle 2-digit years
                if len(year) == 2:
                    year = str(handle_two_digit_year(year))
                
                # Convert month name to number
                month_name_lower = month_name.lower()
                month = month_names.get(month_name_lower)
                
                if month and is_valid_date(year, month, day):
                    return format_date(year, month, day)
            
            # Pattern 5: DD Month YYYY (with spaces, like "15 July 1967")
            space_pattern = re.match(r'^(\d{1,2})-([a-zA-Z]+)-(\d{4})$', date_str)
            if space_pattern:
                day, month_name, year = space_pattern.groups()
                month_name_lower = month_name.lower()
                month = month_names.get(month_name_lower)
                
                if month and is_valid_date(year, month, day):
                    return format_date(year, month, day)
            
            # Pattern 6: YYYY only
            if re.match(r'^\d{4}$', date_str):
                year = date_str
                if is_valid_date(year, 1, 1):
                    return format_date(year, 1, 1)
            
            # Pattern 7: Handle special cases with mixed formats
            # Try to extract numbers and month names separately
            numbers = re.findall(r'\d+', original_date_str)
            month_matches = re.findall(r'[a-zA-Z]+', original_date_str)
            
            if len(numbers) >= 2 and len(month_matches) == 1:
                # Format: DD Month YYYY or Month DD YYYY
                month_name = month_matches[0].lower()
                month = month_names.get(month_name)
                
                if month and len(numbers) >= 2:
                    # Try different combinations
                    for i in range(len(numbers)):
                        for j in range(len(numbers)):
                            if i != j:
                                day_candidate = numbers[i]
                                year_candidate = numbers[j]
                                
                                # Handle 2-digit years
                                if len(year_candidate) == 2:
                                    year_candidate = str(handle_two_digit_year(year_candidate))
                                
                                if is_valid_date(year_candidate, month, day_candidate):
                                    return format_date(year_candidate, month, day_candidate)
            
            # Pattern 8: All numeric with various separators (fallback)
            if len(numbers) == 3:
                # Try different combinations
                combinations = [
                    (numbers[2], numbers[1], numbers[0]),  # DD-MM-YYYY
                    (numbers[2], numbers[0], numbers[1]),  # MM-DD-YYYY
                    (numbers[0], numbers[1], numbers[2]),  # YYYY-MM-DD
                ]
                
                for year_candidate, month_candidate, day_candidate in combinations:
                    # Handle 2-digit years
                    if len(year_candidate) == 2:
                        year_candidate = str(handle_two_digit_year(year_candidate))
                    
                    if is_valid_date(year_candidate, month_candidate, day_candidate):
                        return format_date(year_candidate, month_candidate, day_candidate)
            
            # If all else fails, return None
            return None
            
        except Exception as e:
            # Log the error for debugging but don't crash
            print(f"Error parsing date '{original_date_str}': {str(e)}")
            return None
    
    # Register as UDF
    from pyspark.sql.functions import udf
    return udf(parse_date_enhanced, StringType())


async def update_metadata_grading(metadata_id: int, grade: str, total_records: int, status_grading: str = "completed"):
    """Update metadata with grading results"""
    query = update(metadata_table).where(
        metadata_table.c.id == metadata_id
    ).values(
        grade=grade,
        total_records=total_records,
        status_grading=status_grading,
    )
    
    await database.execute(query)

def insert_institution_bulk_spark(spark_df, metadata_id: int, institution_name: str, db_config: dict) -> int:
    """
    Improved bulk insert with comprehensive date parsing
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import IntegerType, StringType, DateType
    
    # Create comprehensive date parser UDF
    parse_date_udf = create_enhanced_comprehensive_date_parser()
    
    # Create UDFs for data normalization
    def normalize_gender_udf(gender_value):
        if gender_value is None:
            return None
        gender_str = str(gender_value).strip().upper()
        if gender_str in ['L', 'LAKI-LAKI', 'MALE', '1', 'LAKI', 'M']:
            return 'L'
        elif gender_str in ['P', 'PEREMPUAN', 'FEMALE', '2', 'WANITA', 'F']:
            return 'P'
        return gender_str if gender_str else None
    
    def normalize_status_udf(status_value):
        if status_value is None:
            return None
        status_str = str(status_value).strip().upper()
        if status_str in ['HIDUP', 'ALIVE', '1', 'LIVING']:
            return 'HIDUP'
        elif status_str in ['MATI', 'MENINGGAL', 'DEAD', '0', 'DECEASED']:
            return 'MENINGGAL'
        return status_str if status_str else None
    
    # Register UDFs
    from pyspark.sql.functions import udf
    normalize_gender = udf(normalize_gender_udf, StringType())
    normalize_status = udf(normalize_status_udf, StringType())
    
    # Transform the DataFrame to match institution table schema
    transformed_df = spark_df
    
    # Add constant columns
    transformed_df = transformed_df.withColumn("nama_institusi", F.lit(institution_name))
    transformed_df = transformed_df.withColumn("metadata_id", F.lit(metadata_id))
    transformed_df = transformed_df.withColumn("status_code", F.lit("INSERTED"))
    transformed_df = transformed_df.withColumn("status_type", F.lit("NEW"))
    transformed_df = transformed_df.withColumn("inserted_date", F.current_timestamp())
    transformed_df = transformed_df.withColumn("last_update", F.current_timestamp())
    
    # Map and clean columns based on available columns in source data
    available_columns = spark_df.columns
    
    # Handle NIK
    if 'nik' in available_columns:
        transformed_df = transformed_df.withColumn("nik", F.col("nik").cast(StringType()))
    else:
        transformed_df = transformed_df.withColumn("nik", F.lit(None).cast(StringType()))
    
    # Handle nama_lengkap (try 'nama' first, then 'nama_lengkap')
    if 'nama' in available_columns:
        transformed_df = transformed_df.withColumn("nama_lengkap", F.col("nama").cast(StringType()))
    elif 'nama_lengkap' in available_columns:
        transformed_df = transformed_df.withColumn("nama_lengkap", F.col("nama_lengkap").cast(StringType()))
    else:
        transformed_df = transformed_df.withColumn("nama_lengkap", F.lit(None).cast(StringType()))
    
    # Handle other columns with proper mapping and improved date parsing
    column_mapping = {
        'tempat_lahir': 'tempat_lahir',
        'tanggal_lahir': 'tanggal_lahir', 
        'jenis_kelamin': 'jenis_kelamin',
        'nama_ibu': 'nama_ibu',
        'provinsi': 'provinsi',
        'kabupaten': 'kabupaten',
        'kecamatan': 'kecamatan',
        'kelurahan': 'kelurahan',
        'status_hidup': 'status_kematian',
        'status_kematian': 'status_kematian'
    }

    for source_col, target_col in column_mapping.items():
        if source_col in available_columns:
            if target_col == 'tanggal_lahir':
                # Use comprehensive date parsing
                transformed_df = transformed_df.withColumn(
                    target_col + "_parsed", 
                    parse_date_udf(F.col(source_col).cast(StringType()))
                )
                
                # Convert the parsed string to date
                transformed_df = transformed_df.withColumn(
                    target_col,
                    F.when(
                        F.col(target_col + "_parsed").isNotNull(),
                        F.to_date(F.col(target_col + "_parsed"), 'yyyy-MM-dd')
                    ).otherwise(F.lit(None).cast(DateType()))
                )
                
                # Drop temporary column
                transformed_df = transformed_df.drop(target_col + "_parsed")
                
            elif target_col == 'jenis_kelamin':
                # Normalize gender
                transformed_df = transformed_df.withColumn(
                    target_col, 
                    normalize_gender(F.col(source_col))
                )
            elif target_col == 'status_kematian':
                # Normalize status
                transformed_df = transformed_df.withColumn(
                    target_col, 
                    normalize_status(F.col(source_col))
                )
            else:
                # Regular string columns
                transformed_df = transformed_df.withColumn(
                    target_col, 
                    F.col(source_col).cast(StringType())
                )
        else:
            # Add missing columns with null values
            if target_col == 'tanggal_lahir':
                transformed_df = transformed_df.withColumn(target_col, F.lit(None).cast(DateType()))
            else:
                transformed_df = transformed_df.withColumn(target_col, F.lit(None).cast(StringType()))
    
    # Add missing columns with appropriate types
    if 'match_score' not in transformed_df.columns:
        transformed_df = transformed_df.withColumn('match_score', F.lit(None).cast("decimal(5,2)"))
    
    # Select only the required columns in the correct order
    required_columns = [
        'nama_institusi', 'nik', 'nama_lengkap', 'tempat_lahir', 'tanggal_lahir',
        'jenis_kelamin', 'nama_ibu', 'status_kematian', 'provinsi', 'kabupaten',
        'kecamatan', 'kelurahan', 'match_score', 'status_code', 'status_type',
        'inserted_date', 'last_update', 'metadata_id'
    ]
    
    final_df = transformed_df.select(*required_columns)
    
    # Debug: Show some sample data to verify date parsing
    print("Sample of parsed data:")
    final_df.select("tanggal_lahir").show(10, truncate=False)
    
    # Get record count before insertion
    record_count = final_df.count()
    
    # JDBC connection properties
    jdbc_properties = {
        "user": db_config["username"],
        "password": db_config["password"],
        "driver": "org.postgresql.Driver",
        "batchsize": "10000",
        "isolationLevel": "READ_COMMITTED"
    }
    
    # Write to database using JDBC
    final_df.write \
        .mode("append") \
        .option("numPartitions", "4") \
        .jdbc(
            url=db_config["jdbc_url"],
            table="institution",
            properties=jdbc_properties
        )
    
    print(f"Successfully inserted {record_count} records using PySpark JDBC")
    return record_count


async def insert_institution_batch_traditional(rows_data: List[Dict[str, Any]], metadata_id: int, institution_name: str) -> int:
    """Traditional batch insert as fallback when JDBC fails"""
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
                'tanggal_lahir': _format_date_for_db_comprehensive(_get_mapped_value(row, 'tanggal_lahir', column_mapping)),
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

# Helper functions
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

def _format_date_for_db_comprehensive(date_value: Any) -> Optional[Any]:
    """Comprehensive date formatting for database storage"""
    if date_value is None:
        return None

    from datetime import datetime, date
    import pandas as pd
    import re
    
    try:
        if hasattr(date_value, 'to_pydatetime'):
            return date_value.to_pydatetime().date()
        
        if pd.isna(date_value):
            return None
            
        if isinstance(date_value, date):
            return date_value

        if isinstance(date_value, datetime):
            return date_value.date()

        if isinstance(date_value, str):
            date_str = str(date_value).strip()
            if not date_str:
                return None

            # Month name mappings
            month_names = {
                'jan': 1, 'january': 1, 'feb': 2, 'february': 2, 'mar': 3, 'march': 3,
                'apr': 4, 'april': 4, 'may': 5, 'jun': 6, 'june': 6,
                'jul': 7, 'july': 7, 'aug': 8, 'august': 8, 'sep': 9, 'september': 9,
                'oct': 10, 'october': 10, 'nov': 11, 'november': 11, 'dec': 12, 'december': 12
            }

            # Try comprehensive parsing
            try:
                # Handle various separators
                date_str = re.sub(r'[/\s]+', '-', date_str)
                date_str = re.sub(r'-+', '-', date_str)
                
                # Pattern matching and parsing logic (similar to UDF)
                if re.match(r'^\d{4}-\d{1,2}-\d{1,2}$', date_str):
                    return datetime.strptime(date_str, '%Y-%m-%d').date()
                
                # Add more patterns as needed...
                
                # Fallback to dateutil
                try:
                    from dateutil import parser
                    parsed_date = parser.parse(date_str, dayfirst=True)
                    return parsed_date.date()
                except:
                    pass
                    
            except Exception:
                pass
        
        if isinstance(date_value, (int, float)):
            try:
                from datetime import date, timedelta
                excel_epoch = date(1900, 1, 1)
                return excel_epoch + timedelta(days=int(date_value) - 2)
            except (ValueError, OverflowError):
                pass

        return None
    except Exception as e:
        print(f"Error formatting date {date_value}: {str(e)}")
        return None
    
def get_institution_with_similarity_data(session, metadata_id):
    """
    Fetch institution data with their corresponding similarity data from master table
    
    Args:
        session: SQLAlchemy session
        metadata_id: The metadata ID from frontend
        
    Returns:
        List of dictionaries containing institution data and similarity data
    """
    
    # Step 1: Get all institution data where metadata_id matches and status_code is null or empty
    institution_query = select(institution_table).where(
        and_(
            institution_table.c.metadata_id == metadata_id,
            or_(
                institution_table.c.status_code.is_(None),
                institution_table.c.status_code == ""
            )
        )
    )
    
    institution_results = session.execute(institution_query).fetchall()
    
    # Step 2: For each institution, get corresponding master data through pivot table
    result_data = []
    
    for institution_row in institution_results:
        # Convert institution row to dictionary
        institution_data = {
            "id": institution_row.id,
            "nama_institusi": institution_row.nama_institusi,
            "nik": institution_row.nik,
            "nama_lengkap": institution_row.nama_lengkap,
            "tempat_lahir": institution_row.tempat_lahir,
            "tanggal_lahir": institution_row.tanggal_lahir,
            "jenis_kelamin": institution_row.jenis_kelamin,
            "nama_ibu": institution_row.nama_ibu,
            "status_kematian": institution_row.status_kematian,
            "provinsi": institution_row.provinsi,
            "kabupaten": institution_row.kabupaten,
            "kecamatan": institution_row.kecamatan,
            "kelurahan": institution_row.kelurahan,
            "match_score": float(institution_row.match_score) if institution_row.match_score else None,
            "status_code": institution_row.status_code,
            "status_type": institution_row.status_type,
            "inserted_date": institution_row.inserted_date,
            "last_update": institution_row.last_update,
            "metadata_id": institution_row.metadata_id
        }
        
        # Query to get master data through pivot table
        similarity_query = select(
            master_table,
            pivot_table.c.match_score,
            pivot_table.c.is_match,
            pivot_table.c.reason
        ).select_from(
            pivot_table.join(
                master_table, 
                pivot_table.c.nik == master_table.c.nik
            )
        ).where(
            pivot_table.c.institution_id == str(institution_row.id)
        )
        
        similarity_results = session.execute(similarity_query).fetchall()
        
        # Convert similarity results to list of dictionaries
        similarity_data = []
        for similarity_row in similarity_results:
            master_data = {
                "id": similarity_row.id,
                "nama": similarity_row.nama,
                "nik": similarity_row.nik,
                "nama_lengkap": similarity_row.nama_lengkap,
                "tempat_lahir": similarity_row.tempat_lahir,
                "tanggal_lahir": similarity_row.tanggal_lahir,
                "jenis_kelamin": similarity_row.jenis_kelamin,
                "nama_ibu": similarity_row.nama_ibu,
                "status_kematian": similarity_row.status_kematian,
                "provinsi": similarity_row.provinsi,
                "kabupaten": similarity_row.kabupaten,
                "kecamatan": similarity_row.kecamatan,
                "kelurahan": similarity_row.kelurahan,
                "match_score": float(similarity_row.match_score) if similarity_row.match_score else None,
                "is_match": similarity_row.is_match,
                "reason": similarity_row.reason or ""
            }
            
            similarity_data.append({
                "master_data": master_data,
                "reason": similarity_row.reason or ""
            })
        
        # Combine institution data with similarity data
        result_data.append({
            "institution_data": institution_data,
            "similarity_data": similarity_data
        })
    
    return result_data

# Alternative approach using raw SQL if you prefer
def get_institution_with_similarity_data_raw_sql(session, metadata_id):
    """
    Alternative implementation using raw SQL
    """
    
    # Step 1: Get institution data
    institution_sql = """
        SELECT * FROM institution 
        WHERE metadata_id = :metadata_id 
        AND (status_code IS NULL OR status_code = '')
    """
    
    institution_results = session.execute(
        institution_sql, 
        {"metadata_id": metadata_id}
    ).fetchall()
    
    result_data = []
    
    for institution_row in institution_results:
        # Convert to dict (assuming you have a way to convert row to dict)
        institution_data = dict(institution_row._mapping)
        
        # Step 2: Get similarity data for this institution
        similarity_sql = """
            SELECT b.*, a.match_score as pivot_match_score, a.is_match, a.reason
            FROM pivot a 
            JOIN master b ON a.nik = b.nik 
            WHERE a.institution_id = :institution_id
        """
        
        similarity_results = session.execute(
            similarity_sql, 
            {"institution_id": str(institution_row.id)}
        ).fetchall()
        
        similarity_data = []
        for similarity_row in similarity_results:
            master_data = dict(similarity_row._mapping)
            # Remove pivot-specific fields from master_data
            pivot_match_score = master_data.pop('pivot_match_score', None)
            is_match = master_data.pop('is_match', None)
            reason = master_data.pop('reason', '') or ''
            
            # Add pivot fields back to master_data if needed
            master_data['match_score'] = pivot_match_score
            master_data['is_match'] = is_match
            
            similarity_data.append({
                "master_data": master_data,
                "reason": reason
            })
        
        result_data.append({
            "institution_data": institution_data,
            "similarity_data": similarity_data
        })
    
    return result_data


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

# Keep existing helper functions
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
