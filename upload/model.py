from sqlalchemy import (
    Table, Column, Integer, String, Date, DateTime, Numeric,
    MetaData, ForeignKey, func
)

metadata = MetaData()

metadata_table = Table(
    "metadata",
    metadata,
    Column("id", Integer, primary_key=True),
    Column("institution_name", String(255), nullable=True),
    Column("file_name", String(255), nullable=True),
    Column("grade", String(50), nullable=True),
    Column("status_grading", String(50), nullable=True),
    Column("status_proses", String(50), nullable=True),
    Column("total_records", Integer, nullable=True),
    Column("inserted_date", DateTime, server_default=func.now(), nullable=True),
)

institution_table = Table(
    "institution",
    metadata,
    Column("id", Integer, primary_key=True),
    Column("nama_institusi", String(255), nullable=True),
    Column("nik", String(50), nullable=True),
    Column("nama_lengkap", String(255), nullable=True),
    Column("tempat_lahir", String(100), nullable=True),
    Column("tanggal_lahir", Date, nullable=True),
    Column("jenis_kelamin", String(10), nullable=True),
    Column("nama_ibu", String(255), nullable=True),
    Column("status_kematian", String(50), nullable=True),
    Column("provinsi", String(100), nullable=True),
    Column("kabupaten", String(100), nullable=True),
    Column("kecamatan", String(100), nullable=True),
    Column("kelurahan", String(100), nullable=True),
    Column("match_score", Numeric(5, 2), nullable=True),
    Column("status_code", String(50), nullable=True),
    Column("status_type", String(50), nullable=True),
    Column("inserted_date", DateTime, server_default=func.now(), nullable=True),
    Column("last_update", DateTime, server_default=func.now(), nullable=True),
    Column("metadata_id", Integer, ForeignKey("metadata.id"), nullable=True),
)
