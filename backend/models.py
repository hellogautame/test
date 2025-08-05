import sqlalchemy
from .database import metadata
from sqlalchemy.sql import func

works = sqlalchemy.Table(
    "works",
    metadata,
    sqlalchemy.Column("id", sqlalchemy.Integer, primary_key=True),
    sqlalchemy.Column("work_id", sqlalchemy.String, unique=True, index=True),
    sqlalchemy.Column("client_name", sqlalchemy.String),
    sqlalchemy.Column("nature_of_work", sqlalchemy.String),
    sqlalchemy.Column("category_of_work", sqlalchemy.String),
    sqlalchemy.Column("period", sqlalchemy.String),
    sqlalchemy.Column("quotation_given", sqlalchemy.Float),
    sqlalchemy.Column("amount_billed", sqlalchemy.Float),
    sqlalchemy.Column("amount_received", sqlalchemy.Float),
    sqlalchemy.Column("balance_receivable", sqlalchemy.Float),
    sqlalchemy.Column("work_allotted_to", sqlalchemy.String),
    sqlalchemy.Column("udin", sqlalchemy.String, nullable=True),
    sqlalchemy.Column("turnover", sqlalchemy.Float, nullable=True),
    sqlalchemy.Column("net_worth", sqlalchemy.Float, nullable=True),
    sqlalchemy.Column("borrowings", sqlalchemy.Float, nullable=True),
    sqlalchemy.Column("created_at", sqlalchemy.DateTime(timezone=True), server_default=func.now()),
    sqlalchemy.Column("updated_at", sqlalchemy.DateTime(timezone=True), onupdate=func.now()),
    sqlalchemy.Column("version", sqlalchemy.Integer, nullable=False, server_default='1')
)
