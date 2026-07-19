import os
import uuid
import logging
import io
import time
import threading
import camelot
from fastapi import FastAPI, UploadFile, File, HTTPException, status, BackgroundTasks, Request
from fastapi.responses import Response
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.util import get_remote_address
from slowapi.errors import RateLimitExceeded

limiter = Limiter(key_func=get_remote_address)
app = FastAPI(title="Table OCR Service")
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

UPLOAD_DIR = "/tmp/pdf_uploads"
os.makedirs(UPLOAD_DIR, exist_ok=True)

logger = logging.getLogger(__name__)

# In-memory store for tasks
task_store = {}

def cleanup_old_tasks():
    while True:
        time.sleep(300)  # run every 5 minutes
        cutoff = time.time() - 3600 # older than 1 hour
        expired = [k for k, v in task_store.items() if v.get("created_at", 0) < cutoff]
        for k in expired:
            del task_store[k]

threading.Thread(target=cleanup_old_tasks, daemon=True).start()

def process_pdf_background(file_path: str, task_id: str):
    """Heavy CPU task running in a background thread."""
    try:
        tables = camelot.read_pdf(file_path, pages="all")

        if not tables or len(tables) == 0:
            task_store[task_id] = {"status": "FAILED", "error": "No tables found"}
            return

        csv_buffer = io.StringIO()
        tables[0].df.to_csv(csv_buffer, index=False, header=False)

        task_store[task_id] = {"status": "SUCCESS", "csv_data": csv_buffer.getvalue()}

    except Exception as e:
        logger.error(f"Task {task_id} failed: {e}", exc_info=True)
        task_store[task_id] = {"status": "FAILED", "error": "Processing failed"}

    finally:
        if os.path.exists(file_path):
            os.remove(file_path)

@app.get('/healthz', status_code=status.HTTP_200_OK)
async def liveness():
    return {'status': 'healthy'}

@app.get("/readyz")
async def readiness():
    return {"status": "healthy"}

@app.post("/extract/", status_code=202)
@limiter.limit("5/minute")
async def start_extraction(request: Request, background_tasks: BackgroundTasks, file: UploadFile = File(...)):
    if not file.filename.lower().endswith(".pdf"):
        raise HTTPException(status_code=400, detail="Only PDFs allowed.")

    task_id = str(uuid.uuid4())
    saved_path = os.path.join(UPLOAD_DIR, f"{task_id}.pdf")

    MAX_FILE_SIZE = 10 * 1024 * 1024  # 10 MB
    content = await file.read()
    if len(content) > MAX_FILE_SIZE:
        raise HTTPException(status_code=413, detail="File too large. Max 10MB.")
    with open(saved_path, "wb") as f:
        f.write(content)

    task_store[task_id] = {"status": "PENDING", "created_at": time.time()}
    background_tasks.add_task(process_pdf_background, saved_path, task_id)

    return {"task_id": task_id, "status": "PENDING", "poll_url": f"/status/{task_id}"}


@app.get("/status/{task_id}")
def get_task_status(task_id: str):
    task_data = task_store.get(task_id)
    if not task_data:
        raise HTTPException(status_code=404, detail="Task not found")

    if task_data["status"] == "PENDING":
        return {"task_id": task_id, "status": "PROCESSING"}
    elif task_data["status"] == "SUCCESS":
        return {"task_id": task_id, "status": "COMPLETED", "download_url": f"/download/{task_id}"}
    elif task_data["status"] == "FAILED":
        return {"task_id": task_id, "status": "FAILED", "error": task_data["error"]}


@app.get("/download/{task_id}")
def download_csv(task_id: str):
    task_data = task_store.get(task_id)
    if not task_data or task_data["status"] != "SUCCESS":
        raise HTTPException(status_code=400, detail="Task not ready or failed.")

    csv_text = task_data.get("csv_data")
    return Response(
        content=csv_text,
        media_type="text/csv",
        headers={
            "Content-Disposition": f"attachment; filename=extracted_{task_id}.csv"
        },
    )
