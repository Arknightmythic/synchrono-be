from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, isnan, isnull
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, DateType, BooleanType
from .repository import (
    get_all_institution_data, 
    get_all_pivot_data, 
    get_all_master_data
)
import json

# Initialize Spark Session
def get_spark_session():
    """Initialize and return Spark session"""
    spark = SparkSession.builder \
        .appName("InstitutionMatching") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()
    return spark

def create_institution_schema():
    """Define schema for institution data"""
    return StructType([
        StructField("id", IntegerType(), True),
        StructField("nama_institusi", StringType(), True),
        StructField("nik", StringType(), True),
        StructField("nama_lengkap", StringType(), True),
        StructField("tempat_lahir", StringType(), True),
        StructField("tanggal_lahir", DateType(), True),
        StructField("jenis_kelamin", StringType(), True),
        StructField("nama_ibu", StringType(), True),
        StructField("status_kematian", StringType(), True),
        StructField("provinsi", StringType(), True),
        StructField("kabupaten", StringType(), True),
        StructField("kecamatan", StringType(), True),
        StructField("kelurahan", StringType(), True),
        StructField("match_score", FloatType(), True),
        StructField("status_code", StringType(), True),
        StructField("status_type", StringType(), True),
        StructField("metadata_id", IntegerType(), True)
    ])

def create_pivot_schema():
    """Define schema for pivot data"""
    return StructType([
        StructField("id", IntegerType(), True),
        StructField("institution_id", StringType(), True),
        StructField("nik", StringType(), True),
        StructField("match_score", FloatType(), True),
        StructField("is_match", BooleanType(), True),
        StructField("metadata_id", IntegerType(), True),
        StructField("reason", StringType(), True)
    ])

def create_master_schema():
    """Define schema for master data"""
    return StructType([
        StructField("id", IntegerType(), True),
        StructField("nama", StringType(), True),
        StructField("nik", StringType(), True),
        StructField("nama_lengkap", StringType(), True),
        StructField("tempat_lahir", StringType(), True),
        StructField("tanggal_lahir", DateType(), True),
        StructField("jenis_kelamin", StringType(), True),
        StructField("nama_ibu", StringType(), True),
        StructField("status_kematian", StringType(), True),
        StructField("provinsi", StringType(), True),
        StructField("kabupaten", StringType(), True),
        StructField("kecamatan", StringType(), True),
        StructField("kelurahan", StringType(), True)
    ])

async def process_institution_matching(metadata_id: int):
    """
    Process institution matching using PySpark
    """
    spark = get_spark_session()
    
    try:
        # Get data from database
        institution_data = await get_all_institution_data()
        pivot_data = await get_all_pivot_data()
        master_data = await get_all_master_data()
        
        # Convert to list of dictionaries for Spark DataFrame
        institution_rows = [dict(row) for row in institution_data]
        pivot_rows = [dict(row) for row in pivot_data]
        master_rows = [dict(row) for row in master_data]
        
        # Create Spark DataFrames
        institution_df = spark.createDataFrame(institution_rows, create_institution_schema())
        pivot_df = spark.createDataFrame(pivot_rows, create_pivot_schema())
        master_df = spark.createDataFrame(master_rows, create_master_schema())
        
        # Filter institution data by metadata_id and status_code (null or empty)
        filtered_institution_df = institution_df.filter(
            (col("metadata_id") == metadata_id) &
            (col("status_code").isNull() | (col("status_code") == ""))
        )
        
        # Get institution IDs for pivot lookup
        institution_ids = [str(row.id) for row in filtered_institution_df.select("id").collect()]
        
        if not institution_ids:
            return []
        
        # Filter pivot data by institution IDs
        filtered_pivot_df = pivot_df.filter(col("institution_id").isin(institution_ids))
        
        # Get unique NIKs from pivot data
        pivot_niks = [row.nik for row in filtered_pivot_df.select("nik").distinct().collect()]
        
        if not pivot_niks:
            return []
        
        # Filter master data by NIKs
        filtered_master_df = master_df.filter(col("nik").isin(pivot_niks))
        
        # Join operations to get the final result
        # First, join pivot with master to get similar data
        pivot_master_df = filtered_pivot_df.join(
            filtered_master_df, 
            filtered_pivot_df.nik == filtered_master_df.nik, 
            "inner"
        ).select(
            filtered_pivot_df.institution_id,
            filtered_master_df.nik.alias("master_nik"),
            filtered_master_df.nama_lengkap.alias("master_nama_lengkap"),
            filtered_master_df.tempat_lahir.alias("master_tempat_lahir"),
            filtered_master_df.tanggal_lahir.alias("master_tanggal_lahir"),
            filtered_master_df.jenis_kelamin.alias("master_jenis_kelamin"),
            filtered_master_df.nama_ibu.alias("master_nama_ibu"),
            filtered_master_df.status_kematian.alias("master_status_kematian"),
            filtered_master_df.provinsi.alias("master_provinsi"),
            filtered_master_df.kabupaten.alias("master_kabupaten"),
            filtered_master_df.kecamatan.alias("master_kecamatan"),
            filtered_master_df.kelurahan.alias("master_kelurahan")
        )
        
        # Collect results
        institution_results = filtered_institution_df.collect()
        pivot_master_results = pivot_master_df.collect()
        
        # Group similar data by institution_id
        similar_data_grouped = {}
        for row in pivot_master_results:
            inst_id = row.institution_id
            if inst_id not in similar_data_grouped:
                similar_data_grouped[inst_id] = []
            
            similar_data_grouped[inst_id].append({
                "nik": row.master_nik,
                "nama_lengkap": row.master_nama_lengkap,
                "tempat_lahir": row.master_tempat_lahir,
                "tanggal_lahir": str(row.master_tanggal_lahir) if row.master_tanggal_lahir else None,
                "jenis_kelamin": row.master_jenis_kelamin,
                "nama_ibu": row.master_nama_ibu,
                "status_kematian": row.master_status_kematian,
                "provinsi": row.master_provinsi,
                "kabupaten": row.master_kabupaten,
                "kecamatan": row.master_kecamatan,
                "kelurahan": row.master_kelurahan
            })
        
        # Build final response
        result = []
        for institution_row in institution_results:
            institution_dict = {
                "id": institution_row.id,
                "nama_institusi": institution_row.nama_institusi,
                "nik": institution_row.nik,
                "nama_lengkap": institution_row.nama_lengkap,
                "tempat_lahir": institution_row.tempat_lahir,
                "tanggal_lahir": str(institution_row.tanggal_lahir) if institution_row.tanggal_lahir else None,
                "jenis_kelamin": institution_row.jenis_kelamin,
                "nama_ibu": institution_row.nama_ibu,
                "status_kematian": institution_row.status_kematian,
                "provinsi": institution_row.provinsi,
                "kabupaten": institution_row.kabupaten,
                "kecamatan": institution_row.kecamatan,
                "kelurahan": institution_row.kelurahan,
                "match_score": institution_row.match_score,
                "status_code": institution_row.status_code,
                "status_type": institution_row.status_type,
                "metadata_id": institution_row.metadata_id,
                "similar_data": similar_data_grouped.get(str(institution_row.id), [])
            }
            result.append(institution_dict)
        
        return result
        
    except Exception as e:
        raise Exception(f"Error in PySpark processing: {str(e)}")
    finally:
        spark.stop()