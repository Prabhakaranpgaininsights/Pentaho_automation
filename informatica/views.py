from django.shortcuts import render, redirect
from django.http import HttpResponse, JsonResponse, FileResponse
from django.conf import settings
from django.views.decorators.csrf import csrf_exempt
from django.views.decorators.http import require_http_methods, require_GET, require_POST
from django.contrib.auth.decorators import login_required
from django.utils import timezone
from datetime import timedelta
from django.db.models import Sum
from django.core.files.base import ContentFile

import requests
import urllib3
import json
import re
import time
import zipfile
import io
from io import BytesIO
from typing import TypedDict

# ── Self-contained: use THIS app's own models, not transformer's ───────────
from .models import GenerationLog, GeneratedFile, UserApiSettings, UserPreference
from .utils import SYSTEM_PROMPT_INFORMATICA, REFERENCE_MAPPING, REFERENCE_WORKFLOW

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# Informatica-specific file_type values used on GenerationLog / GeneratedFile.
# These describe the actual PowerCenter artifact types this app generates.
FT_MAPPING  = "mapping"
FT_WORKFLOW = "workflow"


# ── Informatica: page ────────────────────────────────────────────────────────
@login_required(login_url='/')
def informatica_generator(request):
    """GET /informatica/ — render the Informatica generator UI (upload + generate)."""
    settings_obj = UserApiSettings.objects.filter(user=request.user).first() or UserApiSettings.objects.last()
    model_name = ((settings_obj.model if settings_obj else settings.ANTHROPIC_MODEL) or "—").replace("claude-", "")
    return render(request, "informatica_generator.html", {
        "active_page": "informatica_generator", "model": model_name,
    })



# ── Informatica: page ────────────────────────────────────────────────────────


def generate_new_workflow(request):
    """GET /informatica/ — render the Informatica generator UI (upload + generate)."""
    settings_obj = UserApiSettings.objects.filter(user=request.user).first() or UserApiSettings.objects.last()
    model_name = ((settings_obj.model if settings_obj else settings.ANTHROPIC_MODEL) or "—").replace("claude-", "")
    return render(request, "new_workflow.html", {
        "active_page": "generate_new_workflow", "model": model_name,
    })

@login_required(login_url='/')
def informatica_map_generator(request):
    """GET /informatica/ — render the Informatica generator UI (upload + generate)."""
    settings_obj = UserApiSettings.objects.filter(user=request.user).first() or UserApiSettings.objects.last()
    model_name = ((settings_obj.model if settings_obj else settings.ANTHROPIC_MODEL) or "—").replace("claude-", "")
    return render(request, "informatica_map_generator.html", {
        "active_page": "informatica_map_generator", "model": model_name,
    })
 
# ── Internal: parse ##MAPPING##/##WORKFLOW## delimited output ───────────────
def _parse_informatica_output(text: str):
    mappings, workflows = [], []
    pattern = re.compile(r"##(MAPPING|WORKFLOW):([^#]+)##\s*(.*?)\s*##END##", re.DOTALL | re.IGNORECASE)

    for match in pattern.finditer(text):
        kind = match.group(1).upper()
        name = match.group(2).strip()
        xml  = match.group(3).strip()
        if not xml.startswith("<?xml"):
            xml = '<?xml version="1.0" encoding="UTF-8"?>\n' + xml

        entry = {"name": name, "filename": f"{name}.xml", "xml": xml}

        if kind == "MAPPING":
            mappings.append(entry)
        else:
            workflows.append(entry)

    return mappings, workflows


def _call_claude_informatica(instructions: str) -> tuple[str, int, int]:
    """
    Send instructions to Claude with the Informatica system prompt.
    Returns (raw_text, input_tokens, output_tokens).
    Raises RuntimeError on non-200 API responses.
    """
    user_prompt = (
        "Read the following instructions carefully.\n"
        "Identify every mapping and workflow described.\n"
        "Generate ALL of them using the delimiter format.\n\n"
        f"--- INSTRUCTIONS ---\n{instructions}\n---\n\n"
        f"--- REFERENCE MAPPING FORMAT ---\n{REFERENCE_MAPPING}\n\n"
        f"--- REFERENCE WORKFLOW FORMAT ---\n{REFERENCE_WORKFLOW}\n\n"
        "Remember: use ##MAPPING:name## ... ##END## and ##WORKFLOW:name## ... ##END## only."
    )

    settings_obj = UserApiSettings.objects.last()
    if not settings_obj:
        raise RuntimeError("No API settings configured. Open API Settings and save a key first.")

    model      = settings_obj.model
    max_tokens = settings_obj.max_tokens
    timeout    = settings_obj.timeout
    api_key    = settings_obj.api_key

    if not api_key:
        raise RuntimeError("No Anthropic API key configured. Open API Settings and save a key first.")
 
    response = requests.post(
        "https://api.anthropic.com/v1/messages",
        headers={
            "x-api-key":         api_key,
            "anthropic-version": "2023-06-01",
            "Content-Type":      "application/json",
        },
        json={
            "model":      model,
            "max_tokens": max_tokens,
            "system":     SYSTEM_PROMPT_INFORMATICA,
            "messages":   [{"role": "user", "content": user_prompt}],
        },
        timeout=timeout,
        verify=False,
    )

    if response.status_code != 200:
        raise RuntimeError(f"Claude API error {response.status_code}: {response.text}")

    body  = response.json()
    text  = body["content"][0]["text"].strip()
    usage = body.get("usage", {})
    return text, usage.get("input_tokens", 0), usage.get("output_tokens", 0)


def _build_informatica_zip(mappings, workflows) -> BytesIO:
    """
    Folder-prefixed zip so mapping vs workflow can be told apart after download —
    both file types share the .xml extension, so the folder is the only signal.
    Produces:
        mapping/<name>.xml
        workflow/<name>.xml
    """
    buf = BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for m in mappings:
            zf.writestr(f"{FT_MAPPING}/{m['filename']}", m["xml"])
        for w in workflows:
            zf.writestr(f"{FT_WORKFLOW}/{w['filename']}", w["xml"])
    buf.seek(0)
    return buf


# ── Generate mapping, workflow, or both ──────────────────────────────────────
@login_required(login_url='/')
@csrf_exempt
@require_http_methods(["POST"])
def generate_informatica(request):
    """
    POST /informatica/generate/
    Accepts steps_file or steps_text. Generates mapping(s) and/or workflow(s)
    depending on what Claude parses out, and returns a ZIP.
    Also used for the dedicated /informatica/generate-mapping/ and
    /informatica/generate-workflow/ endpoints via the `only` kwarg.
    """
    only = request.GET.get("only")  # None | "mapping" | "workflow"

    prefs, _ = UserPreference.objects.get_or_create(id=1)
    folder_name = prefs.folder_name or "informatica_files"

    uploaded_file = request.FILES.get("steps_file")
    if uploaded_file:
        try:
            instructions = uploaded_file.read().decode("utf-8")
        except UnicodeDecodeError:
            return JsonResponse({"error": "Uploaded file must be UTF-8 encoded."}, status=400)
    else:
        instructions = request.POST.get("steps_text", "").strip()

    if not instructions:
        return JsonResponse({"error": "No instructions provided. Send steps_file or steps_text."}, status=400)

    t0 = int(time.time() * 1000)
    try:
        raw_output, in_tok, out_tok = _call_claude_informatica(instructions)
    except requests.exceptions.RequestException as exc:
        GenerationLog.objects.create(
            filename=folder_name + ".zip", file_type=FT_MAPPING, platform="informatica",
            status="error", error_message=str(exc)[:500],
            duration_ms=int(time.time() * 1000) - t0,
        )
        return JsonResponse({"error": f"Network error calling Claude: {exc}"}, status=502)
    except RuntimeError as exc:
        GenerationLog.objects.create(
            filename=folder_name + ".zip", file_type=FT_MAPPING, platform="informatica",
            status="error", error_message=str(exc)[:500],
            duration_ms=int(time.time() * 1000) - t0,
        )
        return JsonResponse({"error": str(exc)}, status=500)

    duration_ms = int(time.time() * 1000) - t0
    mappings, workflows = _parse_informatica_output(raw_output)

    if only == "mapping":
        workflows = []
    elif only == "workflow":
        mappings = []

    if not mappings and not workflows:
        GenerationLog.objects.create(
            filename=folder_name + ".zip", file_type=FT_MAPPING, platform="informatica",
            status="error", error_message="No files parsed from Claude output",
            input_tokens=in_tok, output_tokens=out_tok, duration_ms=duration_ms,
        )
        return JsonResponse({"error": "Claude returned output but no files could be parsed.",
                              "debug": raw_output[:500]}, status=500)

    # One GenerationLog row per generated file, using real Informatica
    # terminology — "mapping" / "workflow".
    for m in mappings:
        GenerationLog.objects.create(
            filename=m["filename"], file_type=FT_MAPPING, platform="informatica", status="ok",
            step_count=m["xml"].count("<TRANSFORMATION"), input_tokens=in_tok,
            output_tokens=out_tok, duration_ms=duration_ms,
        )
    for w in workflows:
        GenerationLog.objects.create(
            filename=w["filename"], file_type=FT_WORKFLOW, platform="informatica", status="ok",
            step_count=w["xml"].count("<TASK"), input_tokens=in_tok,
            output_tokens=out_tok, duration_ms=duration_ms,
        )

    zip_buffer = _build_informatica_zip(mappings, workflows)
    zip_bytes  = zip_buffer.getvalue()

    # ── Save each file into GeneratedFile, reading the folder prefix
    #    (mapping/ or workflow/) to set the real file_type. ──
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as z:
        for fname in z.namelist():
            if fname.endswith('/'):
                continue

            content = z.read(fname)

            if '/' in fname:
                folder, base = fname.split('/', 1)
            else:
                folder, base = '', fname

            file_type = FT_MAPPING if folder == FT_MAPPING else FT_WORKFLOW
            name = base.rsplit('.', 1)[0]

            gf = GeneratedFile(
                name=name,
                file_type=file_type,
                size_bytes=len(content),
                source="informatica_generator",
            )
            gf.file.save(base, ContentFile(content), save=True)

    response = HttpResponse(zip_buffer.read(), content_type="application/zip")
    response["Content-Disposition"] = f'attachment; filename="{folder_name}.zip"'
    response["X-Mapping-Count"]  = str(len(mappings))
    response["X-Workflow-Count"] = str(len(workflows))
    response["Access-Control-Expose-Headers"] = "X-Mapping-Count, X-Workflow-Count"
    return response


@login_required(login_url='/')
@csrf_exempt
@require_http_methods(["POST"])
def generate_informatica_mapping(request):
    request.GET = request.GET.copy()
    request.GET["only"] = "mapping"
    return generate_informatica(request)


@login_required(login_url='/')
@csrf_exempt
@require_http_methods(["POST"])
def generate_informatica_workflow(request):
    request.GET = request.GET.copy()
    request.GET["only"] = "workflow"
    return generate_informatica(request)


# ── Informatica dashboard stats ──────────────────────────────────────────────
@login_required(login_url='/')
def dashboard_informatica_stats(request):
    now = timezone.now()
    settings_obj = UserApiSettings.objects.last()
    model = settings_obj.model
    max_tokens = settings_obj.max_tokens
    timeout = settings_obj.timeout
    api_key = settings_obj.api_key

    qs = GenerationLog.objects.filter(platform="informatica")
    qs_week  = qs.filter(created_at__gte=now - timedelta(days=7))
    qs_month = qs.filter(created_at__gte=now - timedelta(days=30))

    total_calls  = qs.count()
    calls_delta  = qs_week.count()
    total_files  = qs.filter(status="ok").count()
    files_delta  = qs_month.filter(status="ok").count()
    fail_count   = qs.filter(status="error").count()
    success_rate = round((total_files / total_calls * 100) if total_calls else 0, 1)

    tok = qs.aggregate(tin=Sum("input_tokens"), tout=Sum("output_tokens"))
    total_in_tok, total_out_tok = tok["tin"] or 0, tok["tout"] or 0

    mapping_count  = qs.filter(file_type=FT_MAPPING,  status="ok").count()
    workflow_count = qs.filter(file_type=FT_WORKFLOW, status="ok").count()

    daily = []
    for i in range(6, -1, -1):
        day = timezone.localdate() - timedelta(days=i)
        daily.append(qs.filter(created_at__date=day).count())

    activity = [{
        "type": row.file_type if row.status == "ok" else "err",
        "name": row.filename,
        "time_ms": int(row.created_at.timestamp() * 1000),
        "tokens": row.total_tokens,
        "ok": row.status == "ok",
    } for row in qs.order_by("-created_at")[:20]]

    prefs, _ = UserPreference.objects.get_or_create(id=1)
    history_limit = prefs.history_limit or 50
    history = [{
        "id": row.pk, "name": row.filename, "type": row.file_type,
        "steps": row.step_count, "tokens": row.total_tokens, "dur": row.duration_s,
        "ok": row.status == "ok", "time_ms": int(row.created_at.timestamp() * 1000),
    } for row in qs.order_by("-created_at")[:history_limit]]

    return JsonResponse({
        # "model": model if settings_obj else "",
        # "max_tokens": max_tokens if settings_obj else None,
        # "timeout": timeout if settings_obj else None,
        # "api_key": api_key if settings_obj else "",
        "model": model,
        "max_tokens": max_tokens,
        "timeout": timeout,
        "api_key": api_key,
        "total_calls": total_calls, "calls_delta": calls_delta,
        "total_files": total_files, "files_delta": files_delta,
        "fail_count": fail_count, "success_rate": success_rate,
        "total_in_tok": total_in_tok, "total_out_tok": total_out_tok,
        "mapping_count":  mapping_count,
        "workflow_count": workflow_count,
        "daily": daily, "activity": activity, "history": history,
    })


# ── API settings (Informatica-scoped) ────────────────────────────────────────
@login_required(login_url='/')
@require_POST
def save_informatica_api_settings(request):
    try:
        data = json.loads(request.body)
        api_key    = data.get("apiKey", "").strip()
        model      = data.get("model")
        max_tokens = int(data.get("maxTokens", 16000))
        timeout    = int(data.get("timeout", 180))

        obj, _ = UserApiSettings.objects.update_or_create(
            user=request.user,
            defaults={"api_key": api_key, "model": model, "max_tokens": max_tokens, "timeout": timeout},
        )
        return JsonResponse({"status": "ok"})
    except Exception as e:
        return JsonResponse({"status": "error", "msg": str(e)}, status=400)


@login_required(login_url='/')
@require_GET
def get_informatica_api_settings(request):
    obj = UserApiSettings.objects.filter(user=request.user).first()
    if not obj:
        return JsonResponse({"status": "ok", "apiKey": "", "model": "", "maxTokens": 16000, "timeout": 180})
    return JsonResponse({
        "status": "ok", "apiKey": obj.api_key, "model": obj.model,
        "maxTokens": obj.max_tokens, "timeout": obj.timeout,
    })


# ── Downloads (Informatica-scoped) ───────────────────────────────────────────
@login_required(login_url='/')
@require_http_methods(["GET"])
def informatica_downloads_list(request):
    ftype = request.GET.get('type', 'all')
    q     = request.GET.get('q', '').strip()
    page  = max(1, int(request.GET.get('page', 1)))
    limit = int(request.GET.get('limit', 20))

    qs = GeneratedFile.objects.all()
    if ftype in (FT_MAPPING, FT_WORKFLOW):
        qs = qs.filter(file_type=ftype)
    if q:
        qs = qs.filter(name__icontains=q)

    total       = qs.count()
    total_pages = max(1, (total + limit - 1) // limit)
    rows        = qs[(page - 1) * limit: page * limit]

    return JsonResponse({
        'total': total, 'total_pages': total_pages, 'page': page, 'limit': limit,
        'rows': [{
            'id': f.id, 'name': f.name, 'type': f.file_type, 'size': f.size_display(),
            'source': f.source, 'time_ms': int(f.created_at.timestamp() * 1000),
            'url': request.build_absolute_uri(f.file.url),
        } for f in rows],
    })



# ── Downloads stats (for badge counts) ─────────────────────────────────────
@login_required(login_url='/')
@require_http_methods(["GET"])
def informatica_downloads_stats(request):
    return JsonResponse({
        'total': GeneratedFile.objects.count(),
        'mapping':   GeneratedFile.objects.filter(file_type='mapping').count(),
        'workflow':   GeneratedFile.objects.filter(file_type='workflow').count(),
        'sql':   GeneratedFile.objects.filter(file_type='sql').count(),
    })


@login_required(login_url='/')
@require_http_methods(["GET"])
def informatica_downloads_stats(request):
    return JsonResponse({
        'total': GeneratedFile.objects.count(),
        'mapping': GeneratedFile.objects.filter(file_type=FT_MAPPING).count(),
        'workflow': GeneratedFile.objects.filter(file_type=FT_WORKFLOW).count(),
    })


@login_required(login_url='/')
@csrf_exempt
@require_http_methods(["DELETE", "POST"])
def informatica_delete_file(request, file_id):
    try:
        gf = GeneratedFile.objects.get(pk=file_id)
        gf.file.delete(save=False)
        gf.delete()
        return JsonResponse({'deleted': True})
    except GeneratedFile.DoesNotExist:
        return JsonResponse({'error': 'File not found'}, status=404)


@login_required(login_url='/')
@csrf_exempt
@require_http_methods(["POST"])
def informatica_delete_all_files(request):
    files = GeneratedFile.objects.all()
    count = files.count()
    for f in files:
        f.file.delete(save=False)
    files.delete()
    return JsonResponse({'deleted': count})


# ── History (Informatica-scoped) ─────────────────────────────────────────────
@login_required(login_url='/')
@csrf_exempt
@require_http_methods(["POST"])
def informatica_clear_history(request):
    deleted, _ = GenerationLog.objects.filter(platform="informatica").delete()
    return JsonResponse({"deleted": deleted})


@login_required(login_url='/')
@require_GET
def informatica_history_list(request):
    file_type = request.GET.get("type", "").lower().strip()
    page      = max(1, int(request.GET.get("page", 1)))
    limit     = min(100, int(request.GET.get("limit", 50)))
    search    = request.GET.get("q", "").strip()

    qs = GenerationLog.objects.filter(platform="informatica")
    if file_type in (FT_MAPPING, FT_WORKFLOW):
        qs = qs.filter(file_type=file_type)
    if search:
        qs = qs.filter(filename__icontains=search)

    total       = qs.count()
    total_pages = max(1, (total + limit - 1) // limit)
    offset      = (page - 1) * limit
    rows        = qs[offset: offset + limit]

    def row_to_dict(r):
        return {
            "id": r.id, "name": r.filename, "type": r.file_type, "steps": r.step_count,
            "tokens": r.total_tokens, "dur": r.duration_s, "ok": r.status == "ok",
            "time_ms": int(r.created_at.timestamp() * 1000), "error": r.error_message,
        }

    return JsonResponse({
        "total": total, "page": page, "limit": limit, "total_pages": total_pages,
        "type": file_type or "all", "search": search,
        "rows": [row_to_dict(r) for r in rows],
    })


# @login_required(login_url='/')
# @require_GET
# def informatica_history_detail(request, pk):
#     try:
#         r = GenerationLog.objects.get(pk=pk, platform="informatica")
#     except GenerationLog.DoesNotExist:
#         return JsonResponse({"error": "Record not found"}, status=404)

#     return JsonResponse({
#         "id": r.id, "name": r.filename, "type": r.file_type, "steps": r.step_count,
#         "tokens": r.total_tokens, "in_tokens": r.input_tokens, "out_tokens": r.output_tokens,
#         "dur": r.duration_s, "ok": r.status == "ok",
#         "time_ms": int(r.created_at.timestamp() * 1000), "error": r.error_message,
#     })


@login_required(login_url='/')
@require_GET
def informatica_history_detail(request, pk):
    try:
        r = GenerationLog.objects.get(pk=pk)

    except GenerationLog.DoesNotExist:
        return JsonResponse({"error": "Record not found"}, status=404)

    return JsonResponse({
        "id":         r.id,
        "name":       r.filename,
        "type":       r.file_type,
        "steps":      r.step_count,                      # ✅ correct field
        "tokens":     r.total_tokens,                    # ✅ use property
        "in_tokens":  r.input_tokens,
        "out_tokens": r.output_tokens,
        "dur":        r.duration_s,                      # ✅ use property
        "ok":         r.status == "ok",                  # ✅ derive from status field
        "time_ms":    int(r.created_at.timestamp() * 1000),
        "error":      r.error_message,
        "prompt_used": "",                               # ✅ field doesn't exist, return empty
        "xml_output":  "",                               # ✅ field doesn't exist, return empty
    })

@login_required(login_url='/')
@require_POST
def informatica_save_api_settings(request):
    try:
        data = json.loads(request.body)
        api_key    = data.get("apiKey", "").strip()
        model      = data.get("model")
        max_tokens = int(data.get("maxTokens", 16000))
        timeout    = int(data.get("timeout", 180))

        obj, _ = UserApiSettings.objects.update_or_create(
            user=request.user,
            defaults={
                "api_key": api_key,
                "model": model,
                "max_tokens": max_tokens,
                "timeout": timeout,
            }
        )

        return JsonResponse({"status": "ok"})
    except Exception as e:
        return JsonResponse({"status": "error", "msg": str(e)}, status=400)
    


@login_required(login_url='/')
@require_GET
def informatica_get_api_settings(request):
    try:
        obj = UserApiSettings.objects.filter(user=request.user).first()
        if not obj:
            return JsonResponse({"status": "no_api", "apiKey": "", "model": "", "maxTokens": 16000, "timeout": 180})
        return JsonResponse({
            "status": "ok",
            "apiKey": obj.api_key,
            "model": obj.model,
            "maxTokens": obj.max_tokens,
            "timeout": obj.timeout
        })
    except Exception as e:
        return JsonResponse({"status": "error", "msg": str(e)}, status=400)




@csrf_exempt
def informatica_save_preferences(request):
    if request.method == "POST":
        data = json.loads(request.body)

        # get first record or create one
        prefs, created = UserPreference.objects.get_or_create(id=1)

        prefs.refresh = data.get("refresh", 60)
        prefs.toast = data.get("toast", True)
        prefs.auto_download = data.get("auto_download", True)
        prefs.debug = data.get("debug", False)
        prefs.history_limit = data.get("history_limit", 50)
        prefs.folder_name = data.get("folder_name", "")
        prefs.save()

        return JsonResponse({"status": "ok"})

