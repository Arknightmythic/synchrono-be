from fastapi import UploadFile
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import re
from datetime import datetime
import logging
import os
from .repository import insert_metadata, update_metadata_grading, insert_institution_bulk_spark, insert_institution_batch_traditional, get_all_metadata
from util.response import successResponse, failedResponse

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

DATA_SOURCE_DIR = Path("data_source")
PROCESSED_DIR = Path("processed_data")
DATA_SOURCE_DIR.mkdir(parents=True, exist_ok=True)
PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

def download_postgresql_driver():
    """Download PostgreSQL JDBC driver if not present"""
    driver_path = Path("postgresql-42.7.3.jar")
    if not driver_path.exists():
        logger.info("Downloading PostgreSQL JDBC driver...")
        try:
            import urllib.request
            url = "https://jdbc.postgresql.org/download/postgresql-42.7.3.jar"
            urllib.request.urlretrieve(url, str(driver_path))
            logger.info(f"Downloaded PostgreSQL driver to {driver_path}")
        except Exception as e:
            logger.error(f"Failed to download PostgreSQL driver: {e}")
            return None
    return str(driver_path.absolute())

def get_spark_session_with_jdbc():
    """Initialize Spark Session with JDBC support for PostgreSQL"""
    # Download driver if needed
    driver_path = download_postgresql_driver()
    
    if driver_path is None:
        logger.warning("PostgreSQL driver not available, falling back to non-JDBC mode")
        return SparkSession.builder \
            .appName("DataGradingSystem") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
            .getOrCreate()
    
    return SparkSession.builder \
        .appName("DataGradingSystem") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.jars", driver_path) \
        .config("spark.driver.extraClassPath", driver_path) \
        .config("spark.executor.extraClassPath", driver_path) \
        .getOrCreate()

def get_database_config():
    """Get database configuration for JDBC connection"""
    return {
        "jdbc_url": f"jdbc:postgresql://{os.getenv('DB_HOST', 'localhost')}:{os.getenv('DB_PORT', '5432')}/{os.getenv('DB_NAME', 'your_db')}",
        "username": os.getenv('DB_USER', 'your_user'),
        "password": os.getenv('DB_PASSWORD', 'your_password')
    }


def calculate_completeness_percentage(df, column_name):
    """
    Calculate completeness percentage for a column
    For NIK: checks for valid 16-digit format
    For other columns: checks for non-null and non-empty values
    """
    from pyspark.sql import functions as F
    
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
            # Fixed regex pattern: removed unmatched closing parenthesis
            non_null_count = int(df.filter(
                F.col(column_name).isNotNull() & 
                (F.length(F.trim(F.col(column_name).cast("string"))) == 16) & 
                F.trim(F.col(column_name).cast("string")).rlike(r'^\d{16}$')
            ).count())
        elif column_type in ['bigint', 'int', 'long', 'integer']:
            # For numeric columns, just check for non-null values
            non_null_count = int(df.filter(F.col(column_name).isNotNull()).count())
        else:
            # For string columns, check for non-null and non-empty values
            non_null_count = int(df.filter(
                F.col(column_name).isNotNull() & 
                (F.length(F.trim(F.col(column_name).cast("string"))) > 0)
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
            # Fixed regex pattern: removed unmatched closing parenthesis
            valid_nik_count = df.filter(
                F.col('nik').isNotNull() & 
                (F.length(F.trim(F.col('nik').cast("string"))) == 16) & 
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

def clean_name_from_titles(name):
    """
    Remove specific titles from names:
    - Ir, Dr (with or without dots)
    - Any degree starting with S. or M. (like S.Farm, M.Kom, etc.)
    Returns cleaned name without these titles
    """
    if name is None:
        return None
    
    name_str = str(name).strip()
    if not name_str:
        return None
    
    # Split by common separators (comma, semicolon)
    name_parts = re.split(r'[,;]', name_str)
    
    cleaned_parts = []
    for part in name_parts:
        part = part.strip()
        if not part:
            continue
        
        # Remove specific title patterns using regex
        # Pattern explanation:
        # \b(Ir\.?|Dr\.?)\b - matches "Ir" or "Dr" with optional dot, word boundaries
        # \b[SM]\.[A-Za-z]+ - matches S. or M. followed by any letters (degrees)
        # \s* - matches any whitespace after the title
        
        cleaned_part = re.sub(r'\b(Ir\.?|Dr\.?)\s*|\b[SM]\.[A-Za-z]+\s*', '', part, flags=re.IGNORECASE)
        
        # Clean up extra spaces
        cleaned_part = re.sub(r'\s+', ' ', cleaned_part.strip())
        
        if cleaned_part:
            cleaned_parts.append(cleaned_part)
    
    # Join all parts
    if not cleaned_parts:
        return None
    
    cleaned_name = ', '.join(cleaned_parts) if len(cleaned_parts) > 1 else cleaned_parts[0]
    
    # Final cleanup - remove leading/trailing commas and extra spaces
    cleaned_name = re.sub(r'^\s*[,;]\s*|\s*[,;]\s*$', '', cleaned_name)
    cleaned_name = re.sub(r'\s+', ' ', cleaned_name.strip())
    
    # If result is empty or just punctuation, return None
    if not cleaned_name or re.match(r'^[^\w\s]*$', cleaned_name):
        return None
    
    return cleaned_name.strip()

def detect_titles_in_name(name):
    """
    Detect if a name contains the specific titles we want to remove:
    - Ir, Dr (with or without dots)
    - Any degree starting with S. or M.
    Returns True if titles are found, False otherwise
    """
    if name is None:
        return False
    
    name_str = str(name).strip().upper()
    
    # Check for Ir, Dr titles and S./M. degree patterns
    title_pattern = r'\b(IR\.?|DR\.?)\b|\b[SM]\.[A-Z]+'
    
    return bool(re.search(title_pattern, name_str))


def enhanced_standardize_name(name):
    """
    Enhanced name standardization that removes titles and standardizes format
    """
    if name is None:
        return None
    
    # First clean titles from the name
    cleaned_name = clean_name_from_titles(name)
    
    if not cleaned_name or not cleaned_name.strip():
        return None
    
    # Then apply standard name formatting
    try:
        # Split by comma to handle multiple names
        name_parts = [part.strip() for part in cleaned_name.split(',') if part.strip()]
        
        standardized_parts = []
        for part in name_parts:
            # Convert to title case and handle special cases
            words = part.strip().split()
            standardized_words = []
            
            for word in words:
                # Convert to title case but handle some special cases
                word_clean = word.strip()
                if word_clean.upper() in ['BIN', 'BINTI', 'ALIAS', 'ALS']:
                    standardized_words.append(word_clean.lower())
                elif word_clean:
                    standardized_words.append(word_clean.title())
            
            if standardized_words:
                standardized_parts.append(' '.join(standardized_words))
        
        if standardized_parts:
            result = ', '.join(standardized_parts)
            return result if result.strip() else None
        
    except Exception as e:
        logger.error(f"Error in enhanced_standardize_name: {e}")
        return None
    
    return None

def test_title_cleaning():
    """Test function to verify title cleaning works"""
    test_names = [
        "Suci Hastuti, S.I.Kom",
        "Ulva Novitasari, M.Ak", 
        "Ozy Riyanti, M.Ak",
        "Dr. John Doe, M.D.",
        "Prof. Jane Smith, Ph.D.",
        "H. Ahmad Sudirman, S.E.",
        "Ir. Budi Santoso, M.T."
    ]
    
    print("Testing title cleaning:")
    for name in test_names:
        cleaned = enhanced_standardize_name(name)
        print(f"Original: '{name}' -> Cleaned: '{cleaned}'")
    
    return True


def enhanced_standardize_dataframe(df):
    """
    Enhanced dataframe standardization that handles titles properly
    and REPLACES original columns with cleaned versions
    """
    from pyspark.sql.types import BooleanType
    from pyspark.sql import functions as F
    
    # Create UDFs for enhanced standardization
    enhanced_standardize_name_udf = udf(enhanced_standardize_name, StringType())
    standardize_date_udf = udf(standardize_date, StringType())
    detect_titles_udf = udf(detect_titles_in_name, BooleanType())
    
    # Apply standardization and REPLACE original columns
    standardized_df = df
    
    # Clean and standardize names - REPLACE original columns
    if 'nama' in df.columns:
        # First add title detection flag for debugging
        standardized_df = standardized_df.withColumn('nama_has_title', 
                                                   detect_titles_udf(F.col('nama')))
        
        # Log some examples before cleaning
        logger.info("Sample names before cleaning:")
        sample_before = standardized_df.select('nama').limit(5).collect()
        for i, row in enumerate(sample_before):
            logger.info(f"  Before cleaning {i+1}: {row['nama']}")
        
        # REPLACE the original nama column with cleaned version
        standardized_df = standardized_df.withColumn('nama', 
                                                   enhanced_standardize_name_udf(F.col('nama')))
        
        # Log some examples after cleaning
        logger.info("Sample names after cleaning:")
        sample_after = standardized_df.select('nama').limit(5).collect()
        for i, row in enumerate(sample_after):
            logger.info(f"  After cleaning {i+1}: {row['nama']}")
    
    if 'nama_ibu' in df.columns:
        # First add title detection flag for debugging
        standardized_df = standardized_df.withColumn('nama_ibu_has_title', 
                                                   detect_titles_udf(F.col('nama_ibu')))
        
        # REPLACE the original nama_ibu column with cleaned version
        standardized_df = standardized_df.withColumn('nama_ibu', 
                                                   enhanced_standardize_name_udf(F.col('nama_ibu')))
    
    # Standardize dates - REPLACE original column
    if 'tanggal_lahir' in df.columns:
        standardized_df = standardized_df.withColumn('tanggal_lahir', 
                                                   standardize_date_udf(F.col('tanggal_lahir')))
    
    # Standardize gender - REPLACE original column
    if 'jenis_kelamin' in df.columns:
        standardized_df = standardized_df.withColumn('jenis_kelamin',
            F.when(F.upper(F.col('jenis_kelamin')).isin(['L', 'LAKI-LAKI', 'MALE', '1']), 'L')
            .when(F.upper(F.col('jenis_kelamin')).isin(['P', 'PEREMPUAN', 'FEMALE', '2']), 'P')
            .otherwise(F.col('jenis_kelamin'))
        )
    
    # Standardize tempat_lahir if exists - REPLACE original column
    if 'tempat_lahir' in df.columns:
        standardized_df = standardized_df.withColumn('tempat_lahir',
            F.when(F.col('tempat_lahir').isNotNull(), 
                 F.initcap(F.trim(F.col('tempat_lahir')))
            ).otherwise(F.col('tempat_lahir'))
        )
    
    # Add data quality flags
    if 'nik' in df.columns:
        standardized_df = standardized_df.withColumn('nik_valid',
            F.when((F.length(F.trim(F.col('nik').cast("string"))) == 16) & 
                 F.trim(F.col('nik').cast("string")).rlike(r'^\d{16}$'), True)
            .otherwise(False)
        )
    
    return standardized_df


def check_dataset_has_titles(df):
    """
    Check if the dataset contains names with titles
    Returns statistics about title presence in the dataset
    """
    from pyspark.sql import functions as F
    
    total_records = df.count()
    
    # Check for titles in 'nama' column
    nama_with_titles = 0
    nama_ibu_with_titles = 0
    
    if 'nama' in df.columns:
        # Create UDF for title detection
        detect_titles_udf = udf(detect_titles_in_name, BooleanType())
        
        # Count names with titles
        nama_with_titles = df.filter(
            F.col('nama').isNotNull() & 
            detect_titles_udf(F.col('nama'))
        ).count()
    
    if 'nama_ibu' in df.columns:
        # Create UDF for title detection
        detect_titles_udf = udf(detect_titles_in_name, BooleanType())
        
        # Count mother names with titles
        nama_ibu_with_titles = df.filter(
            F.col('nama_ibu').isNotNull() & 
            detect_titles_udf(F.col('nama_ibu'))
        ).count()
    
    return {
        'total_records': total_records,
        'nama_with_titles': nama_with_titles,
        'nama_ibu_with_titles': nama_ibu_with_titles,
        'nama_title_percentage': (nama_with_titles / total_records * 100) if total_records > 0 else 0,
        'nama_ibu_title_percentage': (nama_ibu_with_titles / total_records * 100) if total_records > 0 else 0,
        'has_titles': nama_with_titles > 0 or nama_ibu_with_titles > 0
    }

def enhanced_standardize_dataframe(df):
    """
    Enhanced dataframe standardization that handles titles properly
    and REPLACES original columns with cleaned versions
    """
    from pyspark.sql.types import BooleanType
    
    # Create UDFs for enhanced standardization
    enhanced_standardize_name_udf = udf(enhanced_standardize_name, StringType())
    standardize_date_udf = udf(standardize_date, StringType())
    detect_titles_udf = udf(detect_titles_in_name, BooleanType())
    
    # Apply standardization and REPLACE original columns
    standardized_df = df
    
    # Clean and standardize names - REPLACE original columns
    if 'nama' in df.columns:
        # First add title detection flag
        standardized_df = standardized_df.withColumn('nama_has_title', 
                                                   detect_titles_udf(col('nama')))
        # Then REPLACE the original nama column with cleaned version
        standardized_df = standardized_df.withColumn('nama', 
                                                   enhanced_standardize_name_udf(col('nama')))
    
    if 'nama_ibu' in df.columns:
        # First add title detection flag
        standardized_df = standardized_df.withColumn('nama_ibu_has_title', 
                                                   detect_titles_udf(col('nama_ibu')))
        # Then REPLACE the original nama_ibu column with cleaned version
        standardized_df = standardized_df.withColumn('nama_ibu', 
                                                   enhanced_standardize_name_udf(col('nama_ibu')))
    
    # Standardize dates - REPLACE original column
    if 'tanggal_lahir' in df.columns:
        standardized_df = standardized_df.withColumn('tanggal_lahir', 
                                                   standardize_date_udf(col('tanggal_lahir')))
    
    # Standardize gender - REPLACE original column
    if 'jenis_kelamin' in df.columns:
        standardized_df = standardized_df.withColumn('jenis_kelamin',
            when(upper(col('jenis_kelamin')).isin(['L', 'LAKI-LAKI', 'MALE', '1']), 'L')
            .when(upper(col('jenis_kelamin')).isin(['P', 'PEREMPUAN', 'FEMALE', '2']), 'P')
            .otherwise(col('jenis_kelamin'))
        )
    
    # Standardize tempat_lahir if exists - REPLACE original column
    if 'tempat_lahir' in df.columns:
        standardized_df = standardized_df.withColumn('tempat_lahir',
            when(col('tempat_lahir').isNotNull(), 
                 regexp_replace(
                     regexp_replace(upper(trim(col('tempat_lahir'))), r'\s+', ' '),
                     r'^(.)', 
                     regexp_replace(col('tempat_lahir'), r'^(.)', upper(col('tempat_lahir').substr(1, 1)))
                 )
            ).otherwise(col('tempat_lahir'))
        )
    
    # Add data quality flags
    if 'nik' in df.columns:
        standardized_df = standardized_df.withColumn('nik_valid',
            when((length(trim(col('nik').cast("string"))) == 16) & 
                 trim(col('nik').cast("string")).rlike(r'^\d{16}$'), True)
            .otherwise(False)
        )
    
    return standardized_df


def enhanced_grade_data_quality(df):
    """
    Enhanced grading that automatically assigns grade E if titles are detected
    """
    from pyspark.sql import functions as F
    
    # First check if dataset contains titles
    title_stats = check_dataset_has_titles(df)
    
    if title_stats['has_titles']:
        # If titles are found, automatically assign grade E
        logger.info(f"Titles detected in dataset: {title_stats['nama_with_titles']} names with titles, {title_stats['nama_ibu_with_titles']} mother names with titles")
        
        total_records = df.count()
        
        # Calculate basic completeness for reporting
        expected_columns = {
            'nik': 'NIK',
            'nama': 'Name', 
            'tempat_lahir': 'Birth Place',
            'tanggal_lahir': 'Birth Date',
            'jenis_kelamin': 'Gender',
            'nama_ibu': 'Mother Name'
        }
        
        completeness = {}
        for col_name in expected_columns.keys():
            if col_name in df.columns:
                completeness[col_name] = calculate_completeness_percentage(df, col_name)
            else:
                completeness[col_name] = 0
        
        # Calculate NIK completeness
        if 'nik' in df.columns:
            try:
                valid_nik_count = df.filter(
                    F.col('nik').isNotNull() & 
                    (F.length(F.trim(F.col('nik').cast("string"))) == 16) & 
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
        
        result = {
            'grade': 'E',
            'total_records': total_records,
            'completeness': completeness,
            'nik_completeness': nik_completeness,
            'valid_nik_count': valid_nik_count,
            'title_detection': title_stats,
            'grade_reason': 'Titles detected in names - automatically assigned grade E'
        }
        
        return result
    
    # If no titles detected, proceed with normal grading
    return grade_data_quality(df)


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

async def process_and_grade_data_enhanced(file_path: Path, metadata_id: int, institution_name: str):
    """Enhanced process and grade data with proper title cleaning and database insertion"""
    spark = None
    try:
        spark = get_spark_session_with_jdbc()
        db_config = get_database_config()
        
        # Read file based on extension
        df = read_file_to_spark_df(spark, file_path)
        
        logger.info(f"Original data loaded. Total records: {df.count()}")
        logger.info(f"Original columns: {df.columns}")
        
        # Show sample of original data with titles
        logger.info("Sample of original data (first 5 rows):")
        if 'nama' in df.columns:
            sample_names = df.select('nama').limit(5).collect()
            for i, row in enumerate(sample_names):
                logger.info(f"  Original Name {i+1}: {row['nama']}")
        
        # Standardize data and clean titles - THIS REPLACES ORIGINAL COLUMNS
        logger.info("Standardizing data and cleaning titles...")
        df_standardized = enhanced_standardize_dataframe(df)
        
        # Show sample of cleaned data
        logger.info("Sample of cleaned data (first 5 rows):")
        if 'nama' in df_standardized.columns:
            sample_names_clean = df_standardized.select('nama').limit(5).collect()
            for i, row in enumerate(sample_names_clean):
                logger.info(f"  Cleaned Name {i+1}: {row['nama']}")
        
        # Verify title cleaning worked
        if 'nama_has_title' in df_standardized.columns:
            titles_detected = df_standardized.filter(col('nama_has_title') == True).count()
            logger.info(f"Titles detected in original data: {titles_detected} records")
        
        # Grade data quality using the cleaned dataframe
        logger.info("Grading data quality...")
        grading_result = enhanced_grade_data_quality(df_standardized)
        
        logger.info(f"Grading completed. Grade: {grading_result['grade']}")
        
        # Update metadata with grading results
        await update_metadata_grading(
            metadata_id=metadata_id,
            grade=grading_result['grade'],
            total_records=grading_result['total_records'],
            status_grading="COMPLETED"
        )
        
        # Prepare final dataframe for insertion (remove helper columns)
        columns_to_keep = [col for col in df_standardized.columns 
                          if not col.endswith('_has_title') and not col.endswith('_valid')]
        df_final = df_standardized.select(*columns_to_keep)
        
        logger.info(f"Final dataframe columns for insertion: {df_final.columns}")
        
        # Try PySpark bulk insertion first, fallback to traditional method
        logger.info("Attempting PySpark bulk insertion with cleaned data...")
        try:
            inserted_count = insert_institution_bulk_spark(df_final, metadata_id, institution_name, db_config)
            logger.info(f"Successfully inserted {inserted_count} rows using PySpark JDBC")
            insertion_method = "PySpark_JDBC_Bulk"
        except Exception as jdbc_error:
            logger.warning(f"PySpark JDBC insertion failed: {str(jdbc_error)}")
            logger.info("Falling back to traditional batch insertion...")
            
            # Convert to list of dictionaries for traditional insertion
            # Make sure we're using the cleaned data
            rows_data = []
            for row in df_final.collect():
                row_dict = row.asDict()
                # Clean up any None values or empty strings
                processed_row = {}
                for col_name, value in row_dict.items():
                    if value is not None and str(value).strip() != '':
                        processed_row[col_name] = value
                    else:
                        processed_row[col_name] = None
                rows_data.append(processed_row)
            
            logger.info(f"Prepared {len(rows_data)} rows for traditional insertion")
            
            # Show sample of data being inserted
            if rows_data:
                logger.info("Sample of data being inserted:")
                for i, row in enumerate(rows_data[:3]):
                    if 'nama' in row:
                        logger.info(f"  Row {i+1} nama: {row['nama']}")
            
            # Use traditional batch insertion
            inserted_count = await insert_institution_batch_traditional(rows_data, metadata_id, institution_name)
            logger.info(f"Successfully inserted {inserted_count} rows using traditional batch method")
            insertion_method = "Traditional_Batch"
        
        # Save grading report
        report_path = PROCESSED_DIR / f"grading_report_{file_path.stem}.json"
        import json
        
        enhanced_grading_result = {
            **grading_result,
            'metadata_id': metadata_id,
            'institution_name': institution_name,
            'inserted_rows': inserted_count,
            'processed_at': datetime.now().isoformat(),
            'original_file_path': str(file_path),
            'insertion_method': insertion_method
        }
        
        with open(report_path, 'w') as f:
            json.dump(enhanced_grading_result, f, indent=2)
        
        logger.info(f"Processing completed. Grade: {grading_result['grade']}")
        logger.info(f"Inserted {inserted_count} rows with cleaned names")
        
        return {
            "grading_result": enhanced_grading_result,
            "report_file": str(report_path),
            "inserted_rows": inserted_count,
            "metadata_id": metadata_id
        }
        
    except Exception as e:
        try:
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
    """Enhanced upload handler with proper title cleaning and database insertion"""
    try:
        logger.info(f"Starting upload process for file: {file.filename}")
        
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
        
        # Process and grade the data with enhanced title cleaning
        processing_result = await process_and_grade_data_enhanced(file_location, inserted_id, institution_name)
        logger.info(f"Processing completed successfully")
        
        return successResponse(
            {
                "filename": file.filename,
                "metadata_id": inserted_id,
                "institution_name": institution_name,
                "processing_result": processing_result,
                "message": f"File processed successfully with grade: {processing_result['grading_result']['grade']} using {processing_result['grading_result']['insertion_method']}. All titles have been cleaned from names."
            }
        )
        
    except Exception as e:
        logger.error(f"Error in upload handler: {str(e)}")
        
        try:
            if 'inserted_id' in locals():
                await update_metadata_grading(
                    metadata_id=inserted_id,
                    grade="ERROR",
                    total_records=0,
                    status_grading="FAILED"
                )
        except Exception as update_error:
            logger.error(f"Error updating metadata with failure status: {str(update_error)}")

        return failedResponse(str(e))
        

async def getAllMetadata():
    result =  await get_all_metadata()
    return successResponse(result)