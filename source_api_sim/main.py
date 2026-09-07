from fastapi import FastAPI
from pydantic import BaseModel
from datetime import datetime, timezone
from faker import Faker
import random

app = FastAPI()
fake = Faker()

ordered_dates = sorted([fake.date_time_this_year(tzinfo=timezone.utc) for _ in range(10)])

item_db = []

for i in range(10):
    order_date = ordered_dates[i]
    
    updated_at = fake.date_time_between(start_date=order_date, end_date="now", tzinfo=timezone.utc)
    
    item_db.append({
        "order_id": fake.unique.random_int(min=10000, max=99999),
        "customer_id": fake.random_int(min=100, max=999),
        "order_date": order_date,
        "updated_at": updated_at,
        "status": random.choice(['pending', 'completed', 'shipped', 'cancelled']),
        "total_amount": fake.random_int(min=10, max=500)
    })

# class Item(BaseModel):
#     order_id: int
#     customer_id: int
#     order_date: datetime
#     updated_at: datetime
#     status: str
#     total_amount: int

@app.get('/orders')
def orders(updated_since: datetime|None = None):
    if updated_since is None:
        return item_db
    
    return [rec for rec in item_db if rec["updated_at"] >= updated_since]


