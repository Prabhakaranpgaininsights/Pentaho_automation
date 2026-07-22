import schedule
import time
import subprocess
import logging
import sys
import io

# ─────────────────────────────────────────────
#  CONFIGURATION — Edit these values
# ─────────────────────────────────────────────

JOB_SCRIPT_PATH = r"C:\Program Files (x86)\Talend-Studio\studio\workspace\TEST_OMNEX\process\Copy_4_RS_Insurance_ETL_b_0.1.item"
JOB_ARGS = []
LOG_FILE = "talend_scheduler.log"

# ─────────────────────────────────────────────
#  LOGGING SETUP  (UTF-8 safe on Windows)
# ─────────────────────────────────────────────

utf8_stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

handlers = [logging.StreamHandler(utf8_stdout)]
if LOG_FILE:
    handlers.append(logging.FileHandler(LOG_FILE, encoding="utf-8"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  [%(levelname)s]  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=handlers,
)
logger = logging.getLogger(__name__)

# ─────────────────────────────────────────────
#  JOB RUNNER
# ─────────────────────────────────────────────

def run_talend_job():
    logger.info(">> Starting Talend job: %s", JOB_SCRIPT_PATH)
    cmd = [JOB_SCRIPT_PATH] + JOB_ARGS
    try:
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=3600,
        )
        if result.returncode == 0:
            logger.info("[SUCCESS] Talend job completed successfully (exit code 0)")
        else:
            logger.error("[FAILED] Talend job failed (exit code %d)\nSTDERR: %s",
                         result.returncode, result.stderr.strip())
        if result.stdout.strip():
            logger.info("STDOUT:\n%s", result.stdout.strip())
    except FileNotFoundError:
        logger.error("[ERROR] Script not found: %s -- check JOB_SCRIPT_PATH", JOB_SCRIPT_PATH)
    except subprocess.TimeoutExpired:
        logger.error("[ERROR] Talend job timed out after 3600 seconds")
    except Exception as exc:
        logger.exception("[ERROR] Unexpected error: %s", exc)

# ─────────────────────────────────────────────
#  SCHEDULER SETUP
# ─────────────────────────────────────────────

def main():
    logger.info("=" * 55)
    logger.info("  Talend Job Scheduler started")
    logger.info("  Job script : %s", JOB_SCRIPT_PATH)
    logger.info("  Scheduled  : every 1 minute")
    logger.info("=" * 55)

    schedule.every(1).minutes.do(run_talend_job)      # <-- changed line

    logger.info("Waiting... job will run every 1 minute. (Ctrl+C to stop)")

    while True:
        schedule.run_pending()
        time.sleep(10)   # check every 10 seconds for accuracy

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        logger.info("Scheduler stopped by user.")
        