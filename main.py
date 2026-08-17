from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
import duckdb
from contextlib import asynccontextmanager
import logging
import os
import json

# === LOGGING ===
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Global connection
con = None
DB_URL = "https://huggingface.co/datasets/kzropx/icmr-parquet/resolve/main/icmr.parquet"

@asynccontextmanager
async def lifespan(app: FastAPI):
    global con
    logger.info("🟢 Initializing DuckDB on Vercel...")
    
    try:
        # Memory limit Vercel ke hisaab se
        con = duckdb.connect(':memory:')
        con.execute("PRAGMA memory_limit='1GB'")
        con.execute("PRAGMA threads=2")
        con.execute("SET enable_object_cache=true")
        con.execute("INSTALL httpfs; LOAD httpfs;")
        
        logger.info("🔄 Loading full database from HuggingFace...")
        
        # === FULL DATABASE LOAD ===
        con.execute(f"""
            CREATE TABLE icmr AS 
            SELECT * FROM read_parquet('{DB_URL}')
        """)
        
        # === INDEXES (Fast Search) ===
        con.execute("CREATE INDEX idx_phone ON icmr(phoneNumber)")
        con.execute("CREATE INDEX idx_aadhar ON icmr(aadharNumber)")
        con.execute("CREATE INDEX idx_name ON icmr(name)")
        con.execute("CREATE INDEX idx_district ON icmr(district)")
        con.execute("CREATE INDEX idx_state ON icmr(state)")
        
        # Count records
        count = con.execute("SELECT COUNT(*) FROM icmr").fetchone()[0]
        logger.info(f"✅ Full database loaded! {count:,} records ready!")
        
    except Exception as e:
        logger.error(f"❌ Failed: {str(e)}")
        raise
    
    yield
    
    if con:
        con.close()
        logger.info("🔴 Connection closed")

app = FastAPI(
    title="ICMR Database API",
    description="Full ICMR Database Search - 72+ Crore Records",
    version="4.0.0",
    lifespan=lifespan
)

# CORS (Browser access)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

VALID_KEY = "@sahilxalone"

@app.get("/")
def home(key: str = Query(...)):
    if key != VALID_KEY:
        return {"status": "error", "message": "Invalid API key"}
    
    count = con.execute("SELECT COUNT(*) FROM icmr").fetchone()[0]
    return {
        "status": "success",
        "message": "🚀 ICMR Full Database API",
        "total_records": count,
        "validity": "Never Expires 🔥",
        "developer": {"name": "@sahilxalone", "team": "TEAM DARK KNIGHT APIs"}
    }

@app.get("/search")
async def search(
    key: str = Query(...),
    number: str = Query(None, description="Search by Phone Number"),
    aadhar: str = Query(None, description="Search by Aadhar Number"),
    name: str = Query(None, description="Search by Name (Partial)"),
    district: str = Query(None, description="Search by District"),
    state: str = Query(None, description="Search by State"),
    pincode: str = Query(None, description="Search by Pincode"),
    q: str = Query(None, description="Generic Search (All fields)"),
    limit: int = Query(50, description="Max records to return", ge=1, le=1000)
):
    """Search full ICMR database with multiple filters"""
    
    if key != VALID_KEY:
        return {"status": "error", "message": "Invalid API key"}
    
    # Build dynamic query
    conditions = []
    params = []
    
    if number:
        conditions.append("phoneNumber = ?")
        params.append(number)
    
    if aadhar:
        conditions.append("aadharNumber = ?")
        params.append(aadhar)
    
    if name:
        conditions.append("LOWER(name) LIKE LOWER(?)")
        params.append(f"%{name}%")
    
    if district:
        conditions.append("LOWER(district) LIKE LOWER(?)")
        params.append(f"%{district}%")
    
    if state:
        conditions.append("LOWER(state) LIKE LOWER(?)")
        params.append(f"%{state}%")
    
    if pincode:
        conditions.append("pincode = ?")
        params.append(pincode)
    
    if q:
        # Generic search - all text fields
        conditions.append("""
            (LOWER(name) LIKE LOWER(?) OR 
             LOWER(district) LIKE LOWER(?) OR 
             LOWER(state) LIKE LOWER(?) OR 
             LOWER(address) LIKE LOWER(?) OR
             phoneNumber LIKE ? OR
             aadharNumber LIKE ?)
        """)
        q_pattern = f"%{q}%"
        params.extend([q_pattern] * 6)
    
    if not conditions:
        raise HTTPException(400, "At least one search parameter required")
    
    where_clause = " AND ".join(conditions)
    
    query = f"""
        SELECT name, fathersName, phoneNumber, aadharNumber, 
               address, district, pincode, state, town 
        FROM icmr
        WHERE {where_clause}
        LIMIT {limit}
    """
    
    try:
        result = con.execute(query, params).fetchall()
        
        if not result:
            return {
                "status": "success",
                "count": 0,
                "message": "No records found",
                "data": []
            }
        
        columns = [desc[0] for desc in con.description]
        data_list = [dict(zip(columns, row)) for row in result]
        
        return {
            "status": "success",
            "count": len(data_list),
            "limit": limit,
            "data": data_list
        }
        
    except Exception as e:
        logger.error(f"❌ Search error: {str(e)}")
        return {"status": "error", "message": str(e)}

@app.get("/search/advanced")
async def advanced_search(
    key: str = Query(...),
    name: str = Query(None),
    district: str = Query(None),
    state: str = Query(None),
    pincode: str = Query(None),
    phone: str = Query(None),
    aadhar: str = Query(None),
    limit: int = Query(100, le=5000)
):
    """Advanced search with all filters"""
    
    if key != VALID_KEY:
        return {"status": "error", "message": "Invalid API key"}
    
    conditions = []
    params = []
    
    if name:
        conditions.append("LOWER(name) LIKE LOWER(?)")
        params.append(f"%{name}%")
    if district:
        conditions.append("LOWER(district) LIKE LOWER(?)")
        params.append(f"%{district}%")
    if state:
        conditions.append("LOWER(state) LIKE LOWER(?)")
        params.append(f"%{state}%")
    if pincode:
        conditions.append("pincode = ?")
        params.append(pincode)
    if phone:
        conditions.append("phoneNumber = ?")
        params.append(phone)
    if aadhar:
        conditions.append("aadharNumber = ?")
        params.append(aadhar)
    
    if not conditions:
        raise HTTPException(400, "At least one filter required")
    
    where_clause = " AND ".join(conditions)
    
    query = f"""
        SELECT name, fathersName, phoneNumber, aadharNumber, 
               address, district, pincode, state, town 
        FROM icmr
        WHERE {where_clause}
        LIMIT {limit}
    """
    
    result = con.execute(query, params).fetchall()
    columns = [desc[0] for desc in con.description]
    data_list = [dict(zip(columns, row)) for row in result]
    
    return {
        "status": "success",
        "count": len(data_list),
        "limit": limit,
        "data": data_list
    }

@app.get("/stats")
async def stats(key: str = Query(...)):
    if key != VALID_KEY:
        return {"status": "error", "message": "Invalid key"}
    
    total = con.execute("SELECT COUNT(*) FROM icmr").fetchone()[0]
    
    # Top districts
    top_districts = con.execute("""
        SELECT district, COUNT(*) as count 
        FROM icmr 
        WHERE district IS NOT NULL 
        GROUP BY district 
        ORDER BY count DESC 
        LIMIT 10
    """).fetchall()
    
    # Top states
    top_states = con.execute("""
        SELECT state, COUNT(*) as count 
        FROM icmr 
        WHERE state IS NOT NULL 
        GROUP BY state 
        ORDER BY count DESC 
        LIMIT 10
    """).fetchall()
    
    return {
        "status": "success",
        "total_records": total,
        "top_districts": [{"district": d[0], "count": d[1]} for d in top_districts],
        "top_states": [{"state": s[0], "count": s[1]} for s in top_states],
        "validity": "Never Expires 🔥"
    }

@app.get("/stats/full")
async def full_stats(key: str = Query(...)):
    """Complete database statistics"""
    if key != VALID_KEY:
        return {"status": "error", "message": "Invalid key"}
    
    # Count by state
    state_count = con.execute("""
        SELECT state, COUNT(*) as count 
        FROM icmr 
        WHERE state IS NOT NULL 
        GROUP BY state 
        ORDER BY count DESC 
        LIMIT 20
    """).fetchall()
    
    # Count by district
    district_count = con.execute("""
        SELECT district, COUNT(*) as count 
        FROM icmr 
        WHERE district IS NOT NULL 
        GROUP BY district 
        ORDER BY count DESC 
        LIMIT 20
    """).fetchall()
    
    return {
        "status": "success",
        "by_state": [{"state": s[0], "count": s[1]} for s in state_count],
        "by_district": [{"district": d[0], "count": d[1]} for d in district_count]
    }
