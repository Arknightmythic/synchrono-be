from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from dotenv import load_dotenv
import os
from pyspark.sql.functions import col, sum as spark_sum, when, round as spark_round
from io import BytesIO
import pandas as pd
from upload.model import metadata_table, institution_table 
from sqlalchemy import select, or_, and_, func, case
from util.database import database
from sqlalchemy import cast, Integer
from sqlalchemy import literal_column
import pandas as pd
from io import BytesIO

# Load .env
load_dotenv()

# Database connection
db_url = f"jdbc:postgresql://{os.getenv('DB_HOST')}:{os.getenv('DB_PORT')}/{os.getenv('DB_NAME')}"
db_properties = {
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD"),
    "driver": "org.postgresql.Driver"
}

# Start Spark
spark = SparkSession.builder \
    .appName("Filtered Join Count") \
    .config("spark.jars", os.getenv("JAR_PATH")) \
    .config("spark.driver.memory", "4g") \
    .config("spark.executor.memory", "4g") \
    .config("spark.executor.memoryOverhead", "512m") \
    .config("spark.sql.shuffle.partitions", "200") \
    .config("spark.driver.maxResultSize", "1g") \
    .getOrCreate()

# Load tables with aliases
metadata_df = spark.read.jdbc(url=db_url, table="metadata", properties=db_properties).alias("m")
institution_df = spark.read.jdbc(url=db_url, table="institution", properties=db_properties).alias("i")

async def get_all_history_counts():
    auto_match_count = func.sum(
        case((institution_table.c.status_code == "1", literal_column("1")), else_=literal_column("0"))
    ).label("auto_match_count")

    manual_match_count = func.sum(
        case((institution_table.c.status_code == "2", literal_column("1")), else_=literal_column("0"))
    ).label("manual_match_count")

    auto_unmatch_count = func.sum(
        case((institution_table.c.status_code == "3", literal_column("1")), else_=literal_column("0"))
    ).label("auto_unmatch_count")

    manual_unmatch_count = func.sum(
        case((institution_table.c.status_code == "4", literal_column("1")), else_=literal_column("0"))
    ).label("manual_unmatch_count")

    query = (
        select(
            metadata_table.c.id.label("metadata_id"),
            metadata_table.c.institution_name,
            metadata_table.c.file_name,
            metadata_table.c.grade,
            metadata_table.c.inserted_date.label("completed_date"),
            auto_match_count,
            manual_match_count,
            auto_unmatch_count,
            manual_unmatch_count
        )
        .select_from(metadata_table)
        .join(institution_table, metadata_table.c.id == institution_table.c.metadata_id)
        .where(
            or_(
                metadata_table.c.status_proses == "completed",
                metadata_table.c.status_proses == "Completed"
            )
        )
        .group_by(
            metadata_table.c.id,
            metadata_table.c.institution_name,
            metadata_table.c.file_name,
            metadata_table.c.grade,
            metadata_table.c.inserted_date
        )
        .order_by(metadata_table.c.inserted_date.desc())
    )

    return await database.fetch_all(query)

async def getCompletedMetadata():
    query_metadata = select(metadata_table).where(
        or_(
            metadata_table.c.status_proses == "completed",
            metadata_table.c.status_proses == "Completed"
        )
    )

    return await database.fetch_all(query_metadata)

async def countInstitutionByStatusProses(metadata_id: int, status_proses: str):
    query_count = select(func.count()).select_from(institution_table).where(
        (institution_table.c.metadata_id == metadata_id) &
        (institution_table.c.status_code == status_proses)
    )

    
    return await database.fetch_val(query_count)

def getFilteredHistory(status_code: str):
    # Join institution and metadata tables
    df = institution_df.join(
        metadata_df,
        col("i.metadata_id") == col("m.id"),
        how="inner"
    )

    # Apply filter on metadata.status_proses
    df = df.filter(
        (col("m.status_proses") == "Completed") | (col("m.status_proses") == "completed")
    )

    # Perform aggregations
    result = df.groupBy(
        col("i.metadata_id"),
        col("m.institution_name"),
        col("i.last_update")
    ).agg(
        spark_sum(when(col("i.status_code") == "1", 1).otherwise(0)).alias("auto_matched"),
        spark_sum(when(col("i.status_code") == "2", 1).otherwise(0)).alias("manual_matched"),
        spark_sum(when(col("i.status_code").isin("3", "4"), 1).otherwise(0)).alias("unmatched")
    )

    # Add total and unmatched_percentage with division by zero handling
    result = result.withColumn(
        "total",
        col("auto_matched") + col("manual_matched") + col("unmatched")
    ).withColumn(
        "unmatched_percentage",
        when(col("total") == 0, 0.0)  # Handle division by zero
        .otherwise(spark_round((col("unmatched") / col("total")) * 100, 2))
    ).orderBy(col("last_update").desc())

    # Convert PySpark DataFrame to JSON-serializable format
    result_list = result.collect()
    
    # Convert to list of dictionaries
    result_dict = [row.asDict() for row in result_list]
    
    return result_dict

# async def downloadData(match_type: str, metadata_id: str, file_format: str = "csv", grade: str = None):
#     if match_type not in ["match", "unmatch"]:
#         raise ValueError("match_type must be 'match' or 'unmatch'")
    
#     try:
#         metadata_id_int = int(metadata_id)
#     except (ValueError, TypeError):
#         raise ValueError("metadata_id must be a valid integer")

#     # Filter by metadata_id
#     filtered_df = institution_df.filter(col("metadata_id") == metadata_id_int)
    
#     if filtered_df.count() == 0:
#         raise ValueError(f"No data found for metadata_id: {metadata_id}")
    
#     # Filter by match type
#     if match_type == "match":
#         filtered_df = filtered_df.filter(col("status_code").isin(["1", "2"]))
#     else:  # unmatch
#         filtered_df = filtered_df.filter(col("status_code").isin(["3", "4"]))

#     # Convert to pandas
#     pandas_df = filtered_df.toPandas()
    
#     if pandas_df.empty:
#         raise ValueError(f"No {match_type} data found for metadata_id: {metadata_id}")

#     # Apply grade-based column filtering
#     if grade and grade.upper() in ["C", "D", "E"]:
#         # For grades C and D, exclude NIK column
#         if 'nik' in pandas_df.columns:
#             pandas_df = pandas_df.drop('nik', axis=1)
#     # For grades A, B, E or None, include all columns (no changes needed)

#     # Generate file
#     buffer = BytesIO()

#     metadata = await get_metadata_by_id(metadata_id)
    
#     if file_format == "csv":
#         pandas_df.to_csv(buffer, index=False, encoding='utf-8')
#         media_type = "text/csv"
#         filename = f"{metadata['institution_name']} Data with {match_type} data.csv"
#     else:  # xlsx
#         with pd.ExcelWriter(buffer, engine='openpyxl') as writer:
#             pandas_df.to_excel(writer, index=False, sheet_name='Data')
#         media_type = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
#         filename = f"{metadata['institution_name']} Data with {match_type} data.xlsx"
    
#     file_data = buffer.getvalue()
#     return file_data, filename, media_type


async def get_metadata_by_id(metadata_id: int):
    query = select(metadata_table).where(metadata_table.c.id == metadata_id)
    return await database.fetch_one(query)

async def downloadData(match_type: str, metadata_id: str, file_format: str = "csv", grade: str = None):
    """
    Download institution data filtered by match_type.
    Menggunakan SQLAlchemy (bukan Spark) agar selalu baca data terbaru dari DB.
    """

 
    # --- Validasi input ---
    if match_type not in ["match", "unmatch"]:
        raise ValueError("match_type must be 'match' or 'unmatch'")
 
    try:
        metadata_id_int = int(metadata_id)
    except (ValueError, TypeError):
        raise ValueError("metadata_id must be a valid integer")
 
    # --- Tentukan status_code berdasarkan match_type ---
    # "1" = Auto Match, "2" = Manual Match
    # "3" = Auto Unmatch, "4" = Manual Unmatch
    if match_type == "match":
        status_codes = ["1", "2"]
    else:
        status_codes = ["3", "4"]
 
    # --- Query langsung ke DB (selalu fresh) ---
    query = (
        select(institution_table)
        .where(
            and_(
                institution_table.c.metadata_id == metadata_id_int,
                institution_table.c.status_code.in_(status_codes)
            )
        )
    )
 
    rows = await database.fetch_all(query)
 
    if not rows:
        raise ValueError(f"No {match_type} data found for metadata_id: {metadata_id}")
 
    # --- Ambil metadata untuk nama file & grade ---
    metadata = await get_metadata_by_id(metadata_id_int)
    if not metadata:
        raise ValueError(f"Metadata not found for id: {metadata_id}")
 
    resolved_grade = (grade or metadata.get("grade") or "").upper()
 
    # --- Kolom yang ditampilkan per grade ---
    columns_by_grade = {
        "A": ["nik", "nama_lengkap", "tempat_lahir", "tanggal_lahir", "jenis_kelamin", "nama_ibu"],
        "B": ["nik", "nama_lengkap", "tempat_lahir", "tanggal_lahir", "jenis_kelamin", "nama_ibu"],
        "C": ["nama_lengkap", "tempat_lahir", "tanggal_lahir", "jenis_kelamin", "nama_ibu"],
        "D": ["nama_lengkap", "tempat_lahir", "tanggal_lahir", "jenis_kelamin", "nama_ibu"],
        "E": [
            "nama_lengkap", "tempat_lahir", "tanggal_lahir", "nama_ibu",
            "status_kematian", "provinsi", "kabupaten", "kecamatan", "kelurahan"
        ],
    }
 
    # Kolom yang valid ada di tabel institution
    all_table_columns = [c.key for c in institution_table.c]
    desired_columns = columns_by_grade.get(resolved_grade, all_table_columns)
    valid_columns = [col for col in desired_columns if col in all_table_columns]
 
    # --- Konversi rows ke DataFrame pandas ---
    data = []
    for row in rows:
        row_dict = dict(row._mapping)
        filtered_row = {col: row_dict.get(col) for col in valid_columns}
        data.append(filtered_row)
 
    pandas_df = pd.DataFrame(data, columns=valid_columns)
 
    # --- Generate file output ---
    buffer = BytesIO()
    institution_name = metadata.get("institution_name", "unknown")
 
    if file_format == "xlsx":
        with pd.ExcelWriter(buffer, engine="openpyxl") as writer:
            pandas_df.to_excel(writer, index=False, sheet_name="Data")
        media_type = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        filename = f"{institution_name}_{match_type}.xlsx"
    else:  # default csv
        pandas_df.to_csv(buffer, index=False, encoding="utf-8")
        media_type = "text/csv"
        filename = f"{institution_name}_{match_type}.csv"
 
    file_data = buffer.getvalue()
    return file_data, filename, media_type