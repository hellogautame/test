from pydantic import BaseModel
from typing import Optional
from datetime import datetime

class WorkBase(BaseModel):
    work_id: str
    client_name: str
    nature_of_work: str
    category_of_work: str
    period: str
    quotation_given: float
    amount_billed: float
    amount_received: float
    balance_receivable: float
    work_allotted_to: str
    udin: Optional[str] = None
    turnover: Optional[float] = None
    net_worth: Optional[float] = None
    borrowings: Optional[float] = None

class WorkCreate(WorkBase):
    pass

class WorkUpdate(BaseModel):
    client_name: Optional[str] = None
    nature_of_work: Optional[str] = None
    category_of_work: Optional[str] = None
    period: Optional[str] = None
    quotation_given: Optional[float] = None
    amount_billed: Optional[float] = None
    amount_received: Optional[float] = None
    balance_receivable: Optional[float] = None
    work_allotted_to: Optional[str] = None
    udin: Optional[str] = None
    turnover: Optional[float] = None
    net_worth: Optional[float] = None
    borrowings: Optional[float] = None
    version: int

class WorkInDB(WorkBase):
    id: int
    created_at: datetime
    updated_at: Optional[datetime] = None
    version: int

    class Config:
        from_attributes = True
