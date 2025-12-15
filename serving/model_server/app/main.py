# serving/model_server/app/main.py
from fastapi import FastAPI
from .score_ab import router as score_ab_router

app = FastAPI(title="Fraud Model Server")
app.include_router(score_ab_router)
