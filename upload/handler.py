from fastapi import UploadFile
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import re
from datetime import datetime
import logging
from .repository import insert_metadata, insert_institution_batch

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

DATA_SOURCE_DIR = Path("data_source")
PROCESSED_DIR = Path("processed_data")
DATA_SOURCE_DIR.mkdir(parents=True, exist_ok=True)
PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

# Initialize Spark Session with compatible configuration
def get_spark_session():
    return SparkSession.builder \
        .appName("DataGradingSystem") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .getOrCreate()
        

def list_uploaded_files():
    files = []
    for f in DATA_SOURCE_DIR.glob("*"):
        if f.is_file():
            files.append({
                "name": f.name,
                "size": f.stat().st_size,
                "uploaded_at": datetime.fromtimestamp(f.stat().st_mtime).isoformat()
            })
    return {"files": files}

def validate_nik(nik):
    """Validate NIK format - should be 16 digits"""
    if nik is None:
        return False
    nik_str = str(nik).strip()
    return len(nik_str) == 16 and nik_str.isdigit()

def validate_date_format(date_str):
    """Validate date format"""
    if date_str is None:
        return False
    try:
        # Try multiple date formats
        for fmt in ["%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y", "%Y/%m/%d"]:
            try:
                datetime.strptime(str(date_str), fmt)
                return True
            except ValueError:
                continue
        return False
    except:
        return False

def calculate_completeness_percentage(df, column_name):
    """
    Calculate completeness percentage for a column
    For NIK: checks for valid 16-digit format
    For other columns: checks for non-null and non-empty values
    """
    from pyspark.sql import functions as F
    from pyspark.sql import Column
    
    total_count = df.count()
    
    if total_count == 0:
        return 0.0
    
    # Check if column exists in dataframe
    if column_name not in df.columns:
        return 0.0
    
    # Get column data type - make sure we get it as a list of tuples first
    dtypes_list = df.dtypes
    column_type = None
    for col_name, col_type in dtypes_list:
        if col_name == column_name:
            column_type = col_type
            break
    
    if column_type is None:
        return 0.0
    
    # Ensure total_count is a Python int
    total_count = int(total_count)
    
    try:
        # Special handling for NIK column
        if column_name.lower() == 'nik':
            # For NIK, check for valid 16-digit format
            non_null_count = int(df.filter(
                F.col(column_name).isNotNull() & 
                (F.length(F.trim(F.col(column_name).cast("string"))) == F.lit(16)) & 
                F.trim(F.col(column_name).cast("string")).rlike(r'^\d{16})')
            ).count())
        elif column_type in ['bigint', 'int', 'long', 'integer']:
            # For numeric columns, just check for non-null values
            non_null_count = int(df.filter(F.col(column_name).isNotNull()).count())
        else:
            # For string columns, check for non-null and non-empty values
            non_null_count = int(df.filter(
                F.col(column_name).isNotNull() & 
                (F.length(F.trim(F.col(column_name).cast("string"))) > F.lit(0))
            ).count())
        
        # Calculate completeness as pure Python arithmetic
        if total_count == 0:
            return 0.0
        
        completeness_float = (float(non_null_count) / float(total_count)) * 100.0
        return completeness_float
        
    except Exception as e:
        print(f"Error calculating completeness for column {column_name}: {str(e)}")
        return 0.0
        



def standardize_name(name):
    """Standardize name format"""
    if name is None:
        return None
    # Convert to title case and remove extra spaces
    standardized = re.sub(r'\s+', ' ', str(name).strip().title())
    return standardized if standardized else None

def standardize_date(date_str):
    """Standardize date to YYYY-MM-DD format"""
    if date_str is None:
        return None
    
    try:
        date_formats = ["%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y", "%Y/%m/%d"]
        for fmt in date_formats:
            try:
                parsed_date = datetime.strptime(str(date_str), fmt)
                return parsed_date.strftime("%Y-%m-%d")
            except ValueError:
                continue
        return None
    except:
        return None

def grade_data_quality(df):
    """Grade data quality based on the criteria"""
    from pyspark.sql import functions as F
    
    # Define expected columns (adjust based on your actual column names)
    expected_columns = {
        'nik': 'NIK',
        'nama': 'Name', 
        'tempat_lahir': 'Birth Place',
        'tanggal_lahir': 'Birth Date',
        'jenis_kelamin': 'Gender',
        'nama_ibu': 'Mother Name'
    }
    
    # Calculate completeness for each column
    completeness = {}
    for col_name in expected_columns.keys():
        if col_name in df.columns:
            completeness[col_name] = calculate_completeness_percentage(df, col_name)
        else:
            completeness[col_name] = 0
    
    total_records = df.count()
    
    # Count valid NIKs - Fixed the NIK validation logic
    if 'nik' in df.columns:
        try:
            valid_nik_count = df.filter(
                F.col('nik').isNotNull() & 
                (F.length(F.trim(F.col('nik').cast("string"))) == F.lit(16)) & 
                F.trim(F.col('nik').cast("string")).rlike(r'^\d{16}$')
            ).count()
            nik_completeness = (valid_nik_count / total_records) * 100 if total_records > 0 else 0
        except Exception as e:
            print(f"Error calculating NIK completeness: {str(e)}")
            valid_nik_count = 0
            nik_completeness = 0
    else:
        valid_nik_count = 0
        nik_completeness = 0
        print("NIK column not found in dataset")
    
    # Determine grade based on criteria - STRICT ADHERENCE TO REQUIREMENTS
    def determine_grade():
        # Grade A: Complete data with all 6 elements filled + valid 16-digit NIK
        if (nik_completeness >= 95 and 
            completeness.get('nama', 0) >= 95 and
            completeness.get('tempat_lahir', 0) >= 95 and
            completeness.get('tanggal_lahir', 0) >= 95 and
            completeness.get('jenis_kelamin', 0) >= 95 and
            completeness.get('nama_ibu', 0) >= 95):
            return 'A'
        
        # Grade B: Most elements filled with specific thresholds
        # NIK 70% valid, other fields 70% except mother name 60%
        elif (nik_completeness >= 70 and
              completeness.get('nama', 0) >= 70 and
              completeness.get('tempat_lahir', 0) >= 70 and
              completeness.get('tanggal_lahir', 0) >= 70 and
              completeness.get('jenis_kelamin', 0) >= 70 and
              completeness.get('nama_ibu', 0) >= 60):
            return 'B'
        
        # Grade C: Exactly 5 individual data elements present
        # Check if exactly 5 elements from: nama, tempat_lahir, tanggal_lahir, jenis_kelamin, nama_ibu
        # (NIK is not counted for Grade C based on the criteria)
        elements_present = 0
        required_elements_for_c = ['nama', 'tempat_lahir', 'tanggal_lahir', 'jenis_kelamin', 'nama_ibu']
        
        for element in required_elements_for_c:
            if completeness.get(element, 0) > 0:  # Any data present
                elements_present += 1
        
        if (elements_present == 5 and
              completeness.get('nama', 0) == 100 and
              completeness.get('tempat_lahir', 0) == 100 and
              completeness.get('tanggal_lahir', 0) == 100 and
              completeness.get('jenis_kelamin', 0) == 100 and
              completeness.get('nama_ibu', 0) == 100):
            return 'C'
        
        # Grade D: 5 individual data elements with minimum thresholds
        # Similar to B but without NIK requirement
        elif (elements_present >= 5 and
              completeness.get('nama', 0) >= 70 and
              completeness.get('tempat_lahir', 0) >= 70 and
              completeness.get('tanggal_lahir', 0) >= 70 and
              completeness.get('jenis_kelamin', 0) >= 70 and
              completeness.get('nama_ibu', 0) >= 60):
            return 'D'
        
        # Grade E: Minimum 3 elements with specific combinations
        # Check for valid combinations:
        # 1) Nama, tanggal lahir, jenis kelamin
        # 2) Nama, tempat lahir, tanggal lahir  
        # 3) Nama, tempat lahir, nama ibu
        # 4) Nama, tanggal lahir, wilayah (we'll treat tempat_lahir as wilayah)
        
        combination_1 = (completeness.get('nama', 0) > 0 and 
                        completeness.get('tanggal_lahir', 0) > 0 and 
                        completeness.get('jenis_kelamin', 0) > 0)
        
        combination_2 = (completeness.get('nama', 0) > 0 and 
                        completeness.get('tempat_lahir', 0) > 0 and 
                        completeness.get('tanggal_lahir', 0) > 0)
        
        combination_3 = (completeness.get('nama', 0) > 0 and 
                        completeness.get('tempat_lahir', 0) > 0 and 
                        completeness.get('nama_ibu', 0) > 0)
        
        combination_4 = (completeness.get('nama', 0) > 0 and 
                        completeness.get('tanggal_lahir', 0) > 0 and 
                        completeness.get('tempat_lahir', 0) > 0)
        
        if combination_1 or combination_2 or combination_3 or combination_4:
            return 'E'
        
        # If none of the above criteria are met, default to E
        return 'E'
    
    grade = determine_grade()
    
    elements_present_count = 0
    for comp_value in completeness.values():
        if comp_value > 0:
            elements_present_count += 1
    
    debug_info = {
        'elements_present': elements_present_count,
        'nik_completeness': nik_completeness,
        'individual_completeness': completeness
    }

    
    result = {
        'grade': grade,
        'total_records': total_records,
        'completeness': completeness,
        'nik_completeness': nik_completeness,
        'valid_nik_count': valid_nik_count,
        'debug_info': debug_info
    }
    
    return result

def standardize_dataframe(df):
    """Standardize the entire dataframe"""
    
    # Create UDFs for standardization
    standardize_name_udf = udf(standardize_name, StringType())
    standardize_date_udf = udf(standardize_date, StringType())
    
    # Apply standardization
    standardized_df = df
    
    # Standardize names
    if 'nama' in df.columns:
        standardized_df = standardized_df.withColumn('nama_standardized', 
                                                   standardize_name_udf(col('nama')))
    
    if 'nama_ibu' in df.columns:
        standardized_df = standardized_df.withColumn('nama_ibu_standardized', 
                                                   standardize_name_udf(col('nama_ibu')))
    
    # Standardize dates
    if 'tanggal_lahir' in df.columns:
        standardized_df = standardized_df.withColumn('tanggal_lahir_standardized', 
                                                   standardize_date_udf(col('tanggal_lahir')))
    
    # Standardize gender
    if 'jenis_kelamin' in df.columns:
        standardized_df = standardized_df.withColumn('jenis_kelamin_standardized',
            when(upper(col('jenis_kelamin')).isin(['L', 'LAKI-LAKI', 'MALE', '1']), 'L')
            .when(upper(col('jenis_kelamin')).isin(['P', 'PEREMPUAN', 'FEMALE', '2']), 'P')
            .otherwise(col('jenis_kelamin'))
        )
    
    # Add data quality flags
    if 'nik' in df.columns:
        standardized_df = standardized_df.withColumn('nik_valid',
            when((length(col('nik')) == 16) & col('nik').rlike(r'^\d{16}$'), True)
            .otherwise(False)
        )
    
    return standardized_df

def read_file_to_spark_df(spark, file_path: Path):
    """Read different file formats into Spark DataFrame"""
    file_extension = file_path.suffix.lower()
    
    if file_extension == '.csv':
        logger.info(f"Reading CSV file: {file_path}")
        df = spark.read.option("header", "true") \
                      .option("inferSchema", "true") \
                      .option("encoding", "UTF-8") \
                      .csv(str(file_path))
    elif file_extension in ['.xlsx', '.xls']:
        # For Excel files, you might want to use pandas and convert to Spark
        logger.info(f"Reading Excel file: {file_path}")
        try:
            import pandas as pd
            # Read with pandas first
            pandas_df = pd.read_excel(file_path)
            # Convert to Spark DataFrame
            df = spark.createDataFrame(pandas_df)
        except ImportError:
            raise Exception("pandas and openpyxl are required for Excel file support. Install with: pip install pandas openpyxl")
    else:
        raise ValueError(f"Unsupported file format: {file_extension}")
    
    return df

async def process_and_grade_data(file_path: Path, metadata_id: int, institution_name: str):
    """Enhanced process and grade data with proper metadata updates"""
    spark = None
    try:
        spark = get_spark_session()
        
        # Read file based on extension
        df = read_file_to_spark_df(spark, file_path)
        
        logger.info(f"Data loaded successfully. Total records: {df.count()}")
        logger.info(f"Columns: {df.columns}")
        
        # Grade data quality
        logger.info("Grading data quality...")
        grading_result = grade_data_quality(df)
        
        # Update metadata with grading results
        from .repository import update_metadata_grading
        await update_metadata_grading(
            metadata_id=metadata_id,
            grade=grading_result['grade'],
            total_records=grading_result['total_records'],
            status_grading="COMPLETED"
        )
        
        # Standardize data
        logger.info("Standardizing data...")
        standardized_df = standardize_dataframe(df)
        
        # Convert Spark DataFrame to list of dictionaries for database insertion
        logger.info("Preparing data for database insertion...")
        rows_data = []
        for row in standardized_df.collect():
            row_dict = row.asDict()
            # Use standardized columns if available, otherwise use original
            processed_row = {}
            for col in row_dict:
                if col.endswith('_standardized'):
                    # Use standardized version
                    original_col = col.replace('_standardized', '')
                    processed_row[original_col] = row_dict[col]
                elif not any(c.startswith(col + '_') for c in row_dict.keys()):
                    # Use original if no standardized version exists
                    processed_row[col] = row_dict[col]
            rows_data.append(processed_row)
        
        # Insert data into institution table using enhanced repository
        logger.info(f"Inserting {len(rows_data)} rows into institution table...")
        from .repository import insert_institution_batch
        inserted_count = await insert_institution_batch(rows_data, metadata_id, institution_name)
        logger.info(f"Successfully inserted {inserted_count} rows into institution table")
        
        # Save standardized data (optional - you might want to skip this if you're storing in DB)
        output_path = PROCESSED_DIR / f"standardized_{file_path.stem}.parquet"
        standardized_df.write.mode("overwrite").parquet(str(output_path))
        
        # Save grading report with enhanced information
        report_path = PROCESSED_DIR / f"grading_report_{file_path.stem}.json"
        import json
        
        # Enhanced grading result with metadata info
        enhanced_grading_result = {
            **grading_result,
            'metadata_id': metadata_id,
            'institution_name': institution_name,
            'inserted_rows': inserted_count,
            'processed_at': datetime.now().isoformat(),
            'standardized_file_path': str(output_path),
            'original_file_path': str(file_path)
        }
        
        with open(report_path, 'w') as f:
            json.dump(enhanced_grading_result, f, indent=2)
        
        logger.info(f"Processing completed. Grade: {grading_result['grade']}")
        
        return {
            "grading_result": enhanced_grading_result,
            "standardized_file": str(output_path),
            "report_file": str(report_path),
            "inserted_rows": inserted_count,
            "metadata_id": metadata_id
        }
        
    except Exception as e:
        # Update metadata with error status
        try:
            from .repository import update_metadata_grading
            await update_metadata_grading(
                metadata_id=metadata_id,
                grade="ERROR",
                total_records=0,
                status_grading="FAILED"
            )
        except Exception as update_error:
            logger.error(f"Error updating metadata with failure status: {str(update_error)}")
        
        logger.error(f"Error processing file: {str(e)}")
        raise e
    finally:
        if spark:
            spark.stop()



async def uploadHandler(file: UploadFile, institution_name: str):
    """Enhanced upload handler with proper SQLAlchemy model usage"""
    try:
        logger.info(f"Starting upload process for file: {file.filename}")
        
        # Insert metadata using enhanced repository
        from .repository import insert_metadata
        inserted_id = await insert_metadata(
            institution_name=institution_name, 
            file_name=file.filename
        )
        logger.info(f"Metadata inserted with ID: {inserted_id}")
        
        # Save uploaded file
        file_location = DATA_SOURCE_DIR / file.filename
        with open(file_location, "wb") as f:
            content = await file.read()
            f.write(content)
        
        logger.info(f"File uploaded successfully: {file.filename}")
        
        # Process and grade the data - now includes enhanced database operations
        processing_result = await process_and_grade_data(file_location, inserted_id, institution_name)
        
        return {
            "success": True,
            "filename": file.filename,
            "metadata_id": inserted_id,
            "institution_name": institution_name,
            "processing_result": processing_result,
            "message": f"File processed successfully with grade: {processing_result['grading_result']['grade']}"
        }
        
    except Exception as e:
        logger.error(f"Error in upload handler: {str(e)}")
        
        # Try to update metadata with error status if metadata was created
        try:
            if 'inserted_id' in locals():
                from .repository import update_metadata_grading
                await update_metadata_grading(
                    metadata_id=inserted_id,
                    grade="ERROR",
                    total_records=0,
                    status_grading="FAILED"
                )
        except Exception as update_error:
            logger.error(f"Error updating metadata with failure status: {str(update_error)}")
        
        return {
            "success": False,
            "filename": file.filename if file else "Unknown",
            "error": str(e),
            "message": "File processing failed"
        }

async def get_processing_status(metadata_id: int):
    """Get processing status for a specific metadata ID"""
    try:
        from .repository import get_metadata_by_id, count_institution_data_by_metadata
        
        metadata = await get_metadata_by_id(metadata_id)
        if not metadata:
            return {"error": "Metadata not found"}
        
        institution_count = await count_institution_data_by_metadata(metadata_id)
        
        return {
            "metadata_id": metadata_id,
            "institution_name": metadata.get("institution_name"),
            "file_name": metadata.get("file_name"),
            "grade": metadata.get("grade"),
            "status_grading": metadata.get("status_grading"),
            "status_proses": metadata.get("status_proses"),
            "total_records": metadata.get("total_records"),
            "institution_records_count": institution_count,
            "inserted_date": metadata.get("inserted_date")
        }
    except Exception as e:
        logger.error(f"Error getting processing status: {str(e)}")
        return {"error": str(e)}

async def get_institution_data_paginated(metadata_id: int, page: int = 1, page_size: int = 100):
    """Get paginated institution data for a specific metadata ID"""
    try:
        from .repository import get_institution_data_by_metadata, count_institution_data_by_metadata
        
        offset = (page - 1) * page_size
        data = await get_institution_data_by_metadata(metadata_id, limit=page_size, offset=offset)
        total_count = await count_institution_data_by_metadata(metadata_id)
        
        total_pages = (total_count + page_size - 1) // page_size
        
        return {
            "data": data,
            "pagination": {
                "current_page": page,
                "page_size": page_size,
                "total_records": total_count,
                "total_pages": total_pages,
                "has_next": page < total_pages,
                "has_prev": page > 1
            }
        }
    except Exception as e:
        logger.error(f"Error getting paginated institution data: {str(e)}")
        return {"error": str(e)}