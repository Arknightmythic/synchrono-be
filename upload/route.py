from fastapi import APIRouter, Form, UploadFile, File, HTTPException
from fastapi.responses import JSONResponse
from upload.handler import list_uploaded_files, uploadHandler
from pathlib import Path
import json

router = APIRouter(prefix="/upload", tags=["Upload"])

@router.get("/")
async def get_uploaded_files():
    """Get list of uploaded files with metadata"""
    return list_uploaded_files()

@router.post("/")
async def uploadAndGrading(
    file: UploadFile = File(...),
    institution_name: str = Form(...)
):
    """Upload file and automatically grade and standardize data"""
    try:
        # Validate file type - now includes CSV
        if not file.filename.endswith(('.xlsx', '.xls', '.csv')):
            raise HTTPException(
                status_code=400, 
                detail="Only Excel files (.xlsx, .xls) and CSV files (.csv) are supported"
            )
        
        # Process upload and grading
        result = await uploadHandler(file, institution_name)
        
        return {
            "message": f"Uploaded and processed {result['filename']} successfully",
            "filename": result["filename"],
            "grade": result["processing_result"]["grading_result"]["grade"],
            "total_records": result["processing_result"]["grading_result"]["total_records"],
            "completeness": result["processing_result"]["grading_result"]["completeness"],
            "standardized_file": result["processing_result"]["standardized_file"],
            "report_file": result["processing_result"]["report_file"]
        }
        
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/grading-report/{filename}")
async def get_grading_report(filename: str):
    """Get detailed grading report for a processed file"""
    try:
        # Remove file extension for report lookup
        filename_without_ext = Path(filename).stem
        report_path = Path("processed_data") / f"grading_report_{filename_without_ext}.json"
        
        if not report_path.exists():
            raise HTTPException(
                status_code=404, 
                detail="Grading report not found"
            )
        
        with open(report_path, 'r') as f:
            report = json.load(f)
        
        return report
        
    except FileNotFoundError:
        raise HTTPException(
            status_code=404, 
            detail="Grading report not found"
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/processed-files")
async def get_processed_files():
    """Get list of processed/standardized files"""
    try:
        processed_dir = Path("processed_data")
        files = []
        
        for f in processed_dir.glob("*.parquet"):
            if f.is_file():
                # Get corresponding report file
                report_file = processed_dir / f"grading_report_{f.stem.replace('standardized_', '')}.json"
                grade = "N/A"
                
                if report_file.exists():
                    with open(report_file, 'r') as rf:
                        report = json.load(rf)
                        grade = report.get('grade', 'N/A')
                
                files.append({
                    "name": f.name,
                    "size": f.stat().st_size,
                    "grade": grade,
                    "processed_at": f.stat().st_mtime
                })
        
        return {"processed_files": files}
        
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/standards")
async def get_grading_standards():
    """Get the grading standards and criteria"""
    return {
        "grading_criteria": {
            "A": {
                "description": "Complete data with all 6 elements",
                "requirements": [
                    "16-digit NIK validation",
                    "95%+ completeness for all fields: name, birth place, birth date, gender, mother name"
                ]
            },
            "B": {
                "description": "Most data complete with high completeness percentage",
                "requirements": [
                    "70%+ completeness for: name, birth place, birth date, gender",
                    "60%+ completeness for: mother name"
                ]
            },
            "C": {
                "description": "5 individual data elements present",
                "requirements": [
                    "At least 5 out of 6 data elements have some data"
                ]
            },
            "D": {
                "description": "Moderate data completeness",
                "requirements": [
                    "50%+ completeness for: name, birth place, birth date, gender"
                ]
            },
            "E": {
                "description": "Minimum data requirements",
                "requirements": [
                    "At least 3 data elements present",
                    "Basic data formatting applied"
                ]
            }
        },
        "standardization_applied": [
            "Name formatting (Title Case)",
            "Date standardization (YYYY-MM-DD)",
            "Gender normalization (L/P)",
            "NIK validation (16 digits)",
            "Data quality flags added"
        ],
        "supported_formats": ["CSV (.csv)", "Excel (.xlsx, .xls)"]
    }

@router.delete("/processed/{filename}")
async def delete_processed_file(filename: str):
    """Delete processed file and its report"""
    try:
        processed_dir = Path("processed_data")
        filename_without_ext = Path(filename).stem
        
        # Delete parquet file
        parquet_file = processed_dir / f"standardized_{filename_without_ext}.parquet"
        if parquet_file.exists():
            import shutil
            shutil.rmtree(parquet_file)
        
        # Delete report file
        report_file = processed_dir / f"grading_report_{filename_without_ext}.json"
        if report_file.exists():
            report_file.unlink()
        
        return {"message": f"Processed files for {filename} deleted successfully"}
        
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))