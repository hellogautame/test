from fastapi import FastAPI, HTTPException, Depends
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy.orm import sessionmaker
from . import models, schemas, database
from .database import engine, database as db
from sqlalchemy import select, update, delete, insert
from datetime import datetime
from typing import List

models.metadata.create_all(bind=engine)

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Allows all origins
    allow_credentials=True,
    allow_methods=["*"],  # Allows all methods
    allow_headers=["*"],  # Allows all headers
)

@app.on_event("startup")
async def startup():
    await db.connect()

@app.on_event("shutdown")
async def shutdown():
    await db.disconnect()

@app.post("/works/", response_model=schemas.WorkInDB)
async def create_work(work: schemas.WorkCreate):
    query = insert(models.works).values(**work.dict())
    last_record_id = await db.execute(query)
    query = select(models.works).where(models.works.c.id == last_record_id)
    return await db.fetch_one(query)

@app.get("/works/", response_model=List[schemas.WorkInDB])
async def read_works(skip: int = 0, limit: int = 100):
    query = select(models.works).offset(skip).limit(limit)
    return await db.fetch_all(query)

@app.get("/works/{work_id}", response_model=schemas.WorkInDB)
async def read_work(work_id: str):
    query = select(models.works).where(models.works.c.work_id == work_id)
    work = await db.fetch_one(query)
    if work is None:
        raise HTTPException(status_code=404, detail="Work not found")
    return work

@app.put("/works/{work_id}", response_model=schemas.WorkInDB)
async def update_work(work_id: str, work: schemas.WorkUpdate):
    # Optimistic locking check
    query = select(models.works).where(models.works.c.work_id == work_id)
    existing_work = await db.fetch_one(query)
    if existing_work is None:
        raise HTTPException(status_code=404, detail="Work not found")
    if existing_work.version != work.version:
        raise HTTPException(status_code=409, detail="Conflict, the record has been modified by someone else.")

    update_data = work.dict(exclude_unset=True)
    update_data["version"] = existing_work.version + 1

    query = (
        update(models.works)
        .where(models.works.c.work_id == work_id)
        .values(**update_data)
    )
    await db.execute(query)

    query = select(models.works).where(models.works.c.work_id == work_id)
    return await db.fetch_one(query)


@app.delete("/works/{work_id}")
async def delete_work(work_id: str):
    query = delete(models.works).where(models.works.c.work_id == work_id)
    result = await db.execute(query)
    if result == 0:
        raise HTTPException(status_code=404, detail="Work not found")
    return {"ok": True}

@app.get("/reports/peer-review", response_model=list[schemas.WorkInDB])
async def get_peer_review_report():
    """
    For now, this report returns all work items.
    This can be expanded later to include more complex filtering and aggregation.
    """
    query = select(models.works)
    return await db.fetch_all(query)
