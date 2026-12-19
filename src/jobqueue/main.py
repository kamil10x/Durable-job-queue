from fastapi import FastAPI

from .api import router
from .config import get_settings
from .db import make_engine
from .store import JobStore

settings = get_settings()
engine = make_engine(settings.database_url)

app = FastAPI(title="jobqueue")

app.include_router(router)
app.state.store = JobStore(engine)
app.state.job_types = None  # later: set(HANDLERS) to reject unknown types


@app.get("/health")
def healthz() -> dict[str, str]:
    return {"status": "ok"}
