from fastapi import FastAPI

app = FastAPI(title="jobqueue")


@app.get("/health")
def healthz() -> dict[str, str]:
    return {"status": "ok"}
