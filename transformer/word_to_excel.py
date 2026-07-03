from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler
import time
import os
import threading
from datetime import datetime
from docx import Document
import pandas as pd
from openpyxl.styles import Font, PatternFill, Alignment

WATCH_PATH = r"C:\Users\prabhakaranp\OneDrive - GainInsights Solutions Pvt Ltd\powerautomation"
CHECK_INTERVAL = 5
LOG_FILE = os.path.join(WATCH_PATH, "automation_log.txt")

processed_files = {}

def log(msg):
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{timestamp}] {msg}"
    print(line)
    try:
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass

def convert_to_excel(file_path, mode="create"):
    output_file = file_path.replace(".docx", ".xlsx")
    log(f"{'NEW' if mode == 'create' else 'UPDATE'} → {os.path.basename(file_path)}")
    try:
        doc = Document(file_path)
    except Exception as e:
        log(f"Cannot open Word file (still uploading?): {e}")
        return False
    all_data = []
    for table in doc.tables:
        for row in table.rows:
            row_data = [cell.text.strip() for cell in row.cells]
            all_data.append(row_data)
    if all_data:
        df = pd.DataFrame(all_data)
        if all(isinstance(v, str) and not v.replace('.','').replace('-','').isnumeric()
               for v in df.iloc[0]):
            df.columns = df.iloc[0]
            df = df[1:].reset_index(drop=True)
        log(f"   Table: {len(df)} rows × {len(df.columns)} cols")
    else:
        data = [[p.text.strip()] for p in doc.paragraphs if p.text.strip()]
        df = pd.DataFrame(data, columns=["Content"])
        log(f"   Paragraphs: {len(df)} rows")

    with pd.ExcelWriter(output_file, engine="openpyxl") as writer:
        df.to_excel(writer, index=False, sheet_name="Data")
        ws = writer.sheets["Data"]
        for cell in ws[1]:
            cell.fill = PatternFill("solid", start_color="2E75B6")
            cell.font = Font(name="Arial", bold=True, color="FFFFFF", size=11)
            cell.alignment = Alignment(horizontal="center")
        for col in ws.columns:
            max_len = max((len(str(c.value or "")) for c in col), default=10)
            ws.column_dimensions[col[0].column_letter].width = min(max_len + 4, 50)
        ws.freeze_panes = "A2"

    log(f"Excel {'CREATED' if mode == 'create' else 'UPDATED'}: {os.path.basename(output_file)}")
    processed_files[file_path] = os.path.getmtime(file_path)
    return True

def startup_scan():
    log("=" * 50)
    log("STARTUP SCAN — checking all existing files")
    log("=" * 50)
    if not os.path.exists(WATCH_PATH):
        log("Folder not found!")
        return

    docx_files = [
        os.path.join(WATCH_PATH, f)
        for f in os.listdir(WATCH_PATH)
        if f.endswith(".docx") and not f.startswith("~$")
    ]

    if not docx_files:
        log("   No .docx files found in folder.")
        log("=" * 50)
        return

    log(f"   Found {len(docx_files)} Word file(s) — processing all...\n")

    for file_path in docx_files:
        output_file  = file_path.replace(".docx", ".xlsx")
        excel_exists = os.path.exists(output_file)

        if not excel_exists:
            log(f"No Excel found for: {os.path.basename(file_path)} → Converting...")
            convert_to_excel(file_path, mode="create")
        else:
            word_mtime  = os.path.getmtime(file_path)
            excel_mtime = os.path.getmtime(output_file)
            if word_mtime > excel_mtime + 30:             
                log(f"Word newer than Excel: {os.path.basename(file_path)} → Updating...")
                convert_to_excel(file_path, mode="update")
            else:                
                processed_files[file_path] = word_mtime
                log(f"Already up to date : {os.path.basename(file_path)}")

    log("=" * 50)
    log("Startup scan complete\n")

def scan_folder():
    while True:
        time.sleep(CHECK_INTERVAL)
        log("─" * 50)
        log(f"Scheduled scan (every {CHECK_INTERVAL // 60} min)")
        if not os.path.exists(WATCH_PATH):
            log("Folder missing. Retrying next cycle.")
            continue
        docx_files = [
            os.path.join(WATCH_PATH, f)
            for f in os.listdir(WATCH_PATH)
            if f.endswith(".docx") and not f.startswith("~$")
        ]
        if not docx_files:
            log("   No .docx files found.")
            continue

        log(f"Checking {len(docx_files)} file(s)...")

        for file_path in docx_files:
            try:
                output_file   = file_path.replace(".docx", ".xlsx")
                current_mtime = os.path.getmtime(file_path)
                last_mtime    = processed_files.get(file_path, None)
                excel_exists  = os.path.exists(output_file)
                if not excel_exists: 
                    convert_to_excel(file_path, mode="create")
                elif last_mtime is None:         
                    processed_files[file_path] = current_mtime
                    log(f"Registered: {os.path.basename(file_path)}")
                elif current_mtime - last_mtime > 30:   
                    convert_to_excel(file_path, mode="update")
                else:
                    log(f"No change : {os.path.basename(file_path)}")
            except Exception as e:
                log(f"Error [{os.path.basename(file_path)}]: {e}")

        log(f"Next check in {CHECK_INTERVAL // 60} min")

class Handler(FileSystemEventHandler):
    def on_created(self, event):
        if event.is_directory:
            return
        if event.src_path.endswith(".docx") and not os.path.basename(event.src_path).startswith("~$"):
            log(f"INSTANT: New file → {os.path.basename(event.src_path)}")
            time.sleep(3)
            try:
                convert_to_excel(event.src_path, mode="create")
            except Exception as e:
                log(f"Instant create error: {e}")

    def on_modified(self, event):
        if event.is_directory:
            return
        if event.src_path.endswith(".docx") and not os.path.basename(event.src_path).startswith("~$"):
            time.sleep(3)
            current_mtime = os.path.getmtime(event.src_path)
            last_mtime    = processed_files.get(event.src_path, 0)
            if current_mtime - last_mtime > 5:
                log(f"INSTANT: File changed → {os.path.basename(event.src_path)}")
                try:
                    convert_to_excel(event.src_path, mode="update")
                except Exception as e:
                    log(f"Instant update error: {e}")

if __name__ == "__main__":
    if not os.path.exists(WATCH_PATH):
        print("Path not found:", WATCH_PATH)
        exit()

    log("Automation Starting...")
    log(f"   Folder : {WATCH_PATH}")
    log(f"   Check interval: every {CHECK_INTERVAL // 60} minutes")
    startup_scan()
    scan_thread = threading.Thread(target=scan_folder, daemon=True)
    scan_thread.start()
    observer = Observer()
    observer.schedule(Handler(), WATCH_PATH, recursive=False)
    observer.start()

    log("Live monitoring active... Press CTRL+C to stop\n")

    try:
        while True:
            time.sleep(5)
    except KeyboardInterrupt:
        observer.stop()
        log("Stopped.")
    observer.join()



# from watchdog.observers import Observer
# from watchdog.events import FileSystemEventHandler
# import time
# import os
# import threading
# from datetime import datetime
# from docx import Document
# import pandas as pd
# from openpyxl.styles import Font, PatternFill, Alignment
# import win32com.client

# # ==============================
# # Config
# # ==============================
# WATCH_PATH     = r"C:\Users\prabhakaranp\OneDrive - GainInsights Solutions Pvt Ltd\powerautomation"
# CHECK_INTERVAL = 20
# LOG_FILE       = os.path.join(WATCH_PATH, "automation_log.txt")

# EMAIL_RECEIVER = "prabhakaranp@gain-insights.com"
# DATE_FORMAT    = "%A %d.%m.%Y"    # "Monday 17.03.2026"

# processed_files  = {}
# alert_sent_dates = set()


# # ==============================
# # Logger
# # ==============================
# def log(msg):
#     timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
#     line = f"[{timestamp}] {msg}"
#     print(line)
#     try:
#         with open(LOG_FILE, "a", encoding="utf-8") as f:
#             f.write(line + "\n")
#     except Exception:
#         pass


# # ==============================
# # Email via Outlook (no SMTP)
# # ==============================
# def send_email_alert(file_name, today_str, all_columns):
#     alert_key = f"{file_name}_{today_str}"
#     if alert_key in alert_sent_dates:
#         log(f"   Alert already sent today for {file_name} — skipping")
#         return

#     subject = f"[ALERT] Missing date column: {today_str} in {file_name}"
#     body = f"""Hello,

# The automation script found a missing date column.

# File      : {file_name}
# Missing   : {today_str}
# Checked at: {datetime.now().strftime("%Y-%m-%d %H:%M:%S")}

# Columns found in the file:
# {chr(10).join(f"  - {c}" for c in all_columns) if all_columns else "  (no columns found)"}

# Please update the Word document with today's data.

# -- Automation Script"""

#     try:
#         outlook = win32com.client.Dispatch("Outlook.Application")
#         mail         = outlook.CreateItem(0)
#         mail.To      = EMAIL_RECEIVER
#         mail.Subject = subject
#         mail.Body    = body
#         mail.Send()
#         log(f"   EMAIL SENT via Outlook: '{today_str}' missing in {file_name}")
#         alert_sent_dates.add(alert_key)

#     except Exception as e:
#         log(f"   EMAIL FAILED: {e}")
#         log("   → Make sure Microsoft Outlook is open and logged in")


# # ==============================
# # Check today's column
# # ==============================
# def check_today_column(file_path):
#     today_str = datetime.now().strftime(DATE_FORMAT)
#     file_name = os.path.basename(file_path)

#     try:
#         doc = Document(file_path)
#     except Exception as e:
#         log(f"   Cannot open for column check: {e}")
#         return

#     all_headers = []
#     for table in doc.tables:
#         if table.rows:
#             headers = [cell.text.strip() for cell in table.rows[0].cells]
#             all_headers.extend(headers)

#     if not all_headers:
#         log(f"   No table headers found in {file_name}")
#         send_email_alert(file_name, today_str, [])
#         return

#     log(f"   Columns found: {all_headers}")

#     found = any(today_str.lower() in h.lower() for h in all_headers)

#     if found:
#         log(f"   TODAY'S COLUMN FOUND: '{today_str}' in {file_name}")
#     else:
#         log(f"   TODAY'S COLUMN MISSING: '{today_str}' NOT in {file_name}")
#         send_email_alert(file_name, today_str, all_headers)


# # ==============================
# # Convert Word → Excel
# # ==============================
# def convert_to_excel(file_path, mode="create"):
#     output_file = file_path.replace(".docx", ".xlsx")
#     log(f"{'NEW' if mode == 'create' else 'UPDATE'} → {os.path.basename(file_path)}")

#     try:
#         doc = Document(file_path)
#     except Exception as e:
#         log(f"   Cannot open Word file: {e}")
#         return False

#     all_data = []
#     for table in doc.tables:
#         for row in table.rows:
#             row_data = [cell.text.strip() for cell in row.cells]
#             all_data.append(row_data)

#     if all_data:
#         df = pd.DataFrame(all_data)
#         if all(isinstance(v, str) and not v.replace('.','').replace('-','').isnumeric()
#                for v in df.iloc[0]):
#             df.columns = df.iloc[0]
#             df = df[1:].reset_index(drop=True)
#         log(f"   Table: {len(df)} rows x {len(df.columns)} cols")
#     else:
#         data = [[p.text.strip()] for p in doc.paragraphs if p.text.strip()]
#         df = pd.DataFrame(data, columns=["Content"])
#         log(f"   Paragraphs: {len(df)} rows")

#     with pd.ExcelWriter(output_file, engine="openpyxl") as writer:
#         df.to_excel(writer, index=False, sheet_name="Data")
#         ws = writer.sheets["Data"]
#         for cell in ws[1]:
#             cell.fill = PatternFill("solid", start_color="2E75B6")
#             cell.font = Font(name="Arial", bold=True, color="FFFFFF", size=11)
#             cell.alignment = Alignment(horizontal="center")
#         for col in ws.columns:
#             max_len = max((len(str(c.value or "")) for c in col), default=10)
#             ws.column_dimensions[col[0].column_letter].width = min(max_len + 4, 50)
#         ws.freeze_panes = "A2"

#     log(f"   Excel {'CREATED' if mode == 'create' else 'UPDATED'}: {os.path.basename(output_file)}")
#     processed_files[file_path] = os.path.getmtime(file_path)
#     check_today_column(file_path)
#     return True


# # ==============================
# # Startup Scan
# # ==============================
# def startup_scan():
#     log("=" * 50)
#     log("STARTUP SCAN")
#     log("=" * 50)

#     if not os.path.exists(WATCH_PATH):
#         log("Folder not found!")
#         return

#     docx_files = [
#         os.path.join(WATCH_PATH, f)
#         for f in os.listdir(WATCH_PATH)
#         if f.endswith(".docx") and not f.startswith("~$")
#     ]

#     if not docx_files:
#         log("   No .docx files found.")
#         log("=" * 50)
#         return

#     log(f"   Found {len(docx_files)} Word file(s)\n")

#     for file_path in docx_files:
#         output_file  = file_path.replace(".docx", ".xlsx")
#         excel_exists = os.path.exists(output_file)

#         if not excel_exists:
#             log(f"   No Excel for: {os.path.basename(file_path)} → Converting...")
#             convert_to_excel(file_path, mode="create")
#         else:
#             word_mtime  = os.path.getmtime(file_path)
#             excel_mtime = os.path.getmtime(output_file)
#             if word_mtime > excel_mtime + 30:
#                 log(f"   Word newer: {os.path.basename(file_path)} → Updating...")
#                 convert_to_excel(file_path, mode="update")
#             else:
#                 processed_files[file_path] = word_mtime
#                 log(f"   Up to date: {os.path.basename(file_path)}")
#                 check_today_column(file_path)

#     log("=" * 50)
#     log("Startup scan complete\n")


# # ==============================
# # Scheduled Scan
# # ==============================
# def scan_folder():
#     while True:
#         time.sleep(CHECK_INTERVAL)
#         log("─" * 50)
#         log("Scheduled scan")

#         if not os.path.exists(WATCH_PATH):
#             log("Folder missing. Retrying...")
#             continue

#         docx_files = [
#             os.path.join(WATCH_PATH, f)
#             for f in os.listdir(WATCH_PATH)
#             if f.endswith(".docx") and not f.startswith("~$")
#         ]

#         if not docx_files:
#             log("   No .docx files found.")
#             continue

#         for file_path in docx_files:
#             try:
#                 output_file   = file_path.replace(".docx", ".xlsx")
#                 current_mtime = os.path.getmtime(file_path)
#                 last_mtime    = processed_files.get(file_path, None)
#                 excel_exists  = os.path.exists(output_file)

#                 if not excel_exists:
#                     convert_to_excel(file_path, mode="create")
#                 elif last_mtime is None:
#                     processed_files[file_path] = current_mtime
#                     log(f"   Registered: {os.path.basename(file_path)}")
#                     check_today_column(file_path)
#                 elif current_mtime - last_mtime > 30:
#                     convert_to_excel(file_path, mode="update")
#                 else:
#                     log(f"   No change: {os.path.basename(file_path)}")
#                     check_today_column(file_path)

#             except Exception as e:
#                 log(f"   Error [{os.path.basename(file_path)}]: {e}")


# # ==============================
# # Watchdog
# # ==============================
# class Handler(FileSystemEventHandler):

#     def on_created(self, event):
#         if event.is_directory:
#             return
#         if event.src_path.endswith(".docx") and not os.path.basename(event.src_path).startswith("~$"):
#             log(f"INSTANT: New file → {os.path.basename(event.src_path)}")
#             time.sleep(3)
#             try:
#                 convert_to_excel(event.src_path, mode="create")
#             except Exception as e:
#                 log(f"   Instant create error: {e}")

#     def on_modified(self, event):
#         if event.is_directory:
#             return
#         if event.src_path.endswith(".docx") and not os.path.basename(event.src_path).startswith("~$"):
#             time.sleep(3)
#             current_mtime = os.path.getmtime(event.src_path)
#             last_mtime    = processed_files.get(event.src_path, 0)
#             if current_mtime - last_mtime > 5:
#                 log(f"INSTANT: File changed → {os.path.basename(event.src_path)}")
#                 try:
#                     convert_to_excel(event.src_path, mode="update")
#                 except Exception as e:
#                     log(f"   Instant update error: {e}")


# # ==============================
# # MAIN
# # ==============================
# if __name__ == "__main__":

#     if not os.path.exists(WATCH_PATH):
#         print("Path not found:", WATCH_PATH)
#         exit()

#     # Test Outlook is available before starting
#     try:
#         win32com.client.Dispatch("Outlook.Application")
#         log("Outlook connection OK")
#     except Exception as e:
#         log(f"WARNING: Outlook not available — emails will not send. {e}")

#     log("Automation Starting...")
#     log(f"   Folder   : {WATCH_PATH}")
#     log(f"   Interval : every {CHECK_INTERVAL} sec")
#     log(f"   Today    : {datetime.now().strftime(DATE_FORMAT)}")

#     startup_scan()

#     scan_thread = threading.Thread(target=scan_folder, daemon=True)
#     scan_thread.start()

#     observer = Observer()
#     observer.schedule(Handler(), WATCH_PATH, recursive=False)
#     observer.start()

#     log("Live monitoring active... Press CTRL+C to stop\n")

#     try:
#         while True:
#             time.sleep(5)
#     except KeyboardInterrupt:
#         observer.stop()
#         log("Stopped.")
#     observer.join()