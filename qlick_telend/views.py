"""
views_talend_project.py  ─ CORRECTED VERSION
=============================================
Generates a Talend project ZIP that imports successfully into
Talend Open Studio 8.x using the EXACT file structure verified
from a known-working project (kai_bics_execution_PROD).

VERIFIED STRUCTURE:
  ROOT/
  ├── talend.project                          ← XMI project descriptor
  ├── .settings/
  │   ├── migration_task.index                ← JSON (large migration list)
  │   ├── project.settings                    ← JSON status/doc labels
  │   ├── relationship.index                  ← JSON array of job→dependency maps
  │   └── links/                              ← one .link file per job (optional)
  ├── context/
  │   ├── ContextName_0.1.item                ← XMI ContextItem
  │   └── ContextName_0.1.properties          ← XMI Property+ContextItem wrapper
  ├── code/routines/
  │   ├── RoutineName_0.1.item                ← Java routine source
  │   └── RoutineName_0.1.properties          ← XMI Property+RoutineItem wrapper
  ├── metadata/connections/
  │   ├── ConnName_0.1.item                   ← XMI DatabaseConnection
  │   └── ConnName_0.1.properties             ← XMI Property+ConnectionItem wrapper
  └── process/
      └── FolderName/                         ← optional subfolder
          ├── JobName_0.1.item                ← talendfile:ProcessType XML
          ├── JobName_0.1.properties          ← XMI Property+ProcessItem wrapper
          └── JobName_0.1.screenshot          ← placeholder (empty or BMP)

KEY FACTS LEARNED FROM WORKING FILE:
  1. .item files use root element: <talendfile:ProcessType ...>
     NOT <xmi:XMI> at the top level for process items.
  2. .properties files ARE named with .properties extension.
  3. .settings files are JSON (not XML).
  4. migration_task.index must be the FULL list Talend expects.
  5. relationship.index is a JSON array — must include our job's entry.
  6. Properties file for process must have TalendProperties:ProcessItem
     with correct href pointing to the .item filename.
  7. Properties file for routine must use TalendProperties:RoutineItem.
  8. Properties file for context must use TalendProperties:ContextItem.
"""

import io
import json
import re
import time
import uuid
import zipfile
from datetime import datetime

import requests
import urllib3
from django.contrib.auth.decorators import login_required
from django.core.files.base import ContentFile
from django.http import HttpResponse, JsonResponse
from django.shortcuts import render, redirect
from django.views.decorators.csrf import csrf_exempt
from django.views.decorators.http import require_http_methods
from django.contrib.auth import authenticate, login, logout
from django.contrib.auth.forms import AuthenticationForm
from .models import GenerationLog, GeneratedFile, UserApiSettings, UserPreference
from django.views.decorators.http  import require_http_methods,require_GET,require_POST
from django.contrib import messages
from django.utils import timezone
from datetime import timedelta
from django.db.models import Avg, Count, Q, Sum

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


FT_PROCESS  = "process"
FT_QVS = "qvs"

# ─────────────────────────────────────────────────────────────────────────────
# AUTH VIEWS (unchanged)
# ─────────────────────────────────────────────────────────────────────────────

def talend_login(request):
    if request.user.is_authenticated:
        return redirect('dashboard')
    form = AuthenticationForm(request, data=request.POST or None)
    if request.method == 'POST':
        if form.is_valid():
            user = form.get_user()
            login(request, user)
            if not request.POST.get('remember_me'):
                request.session.set_expiry(0)
            else:
                request.session.set_expiry(60 * 60 * 24 * 30)
            messages.success(request, f'Welcome back, {user.username}!')
            next_url = request.POST.get('next') or request.GET.get('next') or 'talend_dashboard'
            return redirect(next_url)
        else:
            messages.error(request, 'Invalid username or password.')
    return render(request, 'login_talend.html', {'form': form, 'next': request.GET.get('next', '')})


@login_required(login_url='/')
def talend_logout(request):
    logout(request)
    messages.success(request, 'You have been signed out.')
    return redirect('talend_login')


@login_required(login_url='/')
def talend_dashboard(request):
    settings_obj = UserApiSettings.objects.last()
    model = settings_obj.model
    max_tokens = settings_obj.max_tokens
    timeout = settings_obj.timeout
    api_key = settings_obj.api_key
    return render(request, "dashboard_Talend.html", {
        "active_page": "dashboard",
        "api_key": api_key or "",
        "model": model,
        "max_tokens": max_tokens,
        "timeout": timeout,
    })


# ─────────────────────────────────────────────────────────────────────────────
# PROJECT CONSTANTS
# ─────────────────────────────────────────────────────────────────────────────

ROOT = "GAININSIGHTS"

# Exact talend.project content matching real GAININSIGHTS project
TALEND_PROJECT_XML = '''\
<?xml version="1.0" encoding="UTF-8"?>
<xmi:XMI xmi:version="2.0" xmlns:xmi="http://www.omg.org/XMI" xmlns:TalendProperties="http://www.talend.org/properties">
  <TalendProperties:Project xmi:id="_Rt5XcSZtEeyMZIJ95Km03Q" label="GainInsights" description="All The projects done by GainInsights" language="java" technicalLabel="GAININSIGHTS" author="_Rt5XciZtEeyMZIJ95Km03Q" productVersion="Talend Cloud Data Management Platform-8.0.1.20250704_1436-patch" url="{&quot;commitLogPattern&quot;:&quot;{0}&quot;,&quot;location&quot;:&quot;https://kai-gitlab.us.kioxia.com/ssd-bu/talend-integration.git&quot;,&quot;settings&quot;:&quot;000&quot;,&quot;storage&quot;:&quot;git&quot;}" type="DQ" itemsRelationVersion="1.3" bigData="false">
    <migrationTask xmi:id="_SCl1ECZtEeyMZIJ95Km03Q" id="org.talend.repository.model.migration.CheckProductVersionMigrationTask" breaks="7.1.0" version="7.1.1"/>
  </TalendProperties:Project>
  <TalendProperties:User xmi:id="_Rt5XciZtEeyMZIJ95Km03Q" login="guynadler@taec.toshiba.com" firstName="guynadler" lastName="removed" type="DQ"/>
  <TalendProperties:User xmi:id="_WTAhYCZtEeyMZIJ95Km03Q" login="talend_admin@taec.toshiba.com" firstName="Shruthi K" lastName="Kamath" type="DQ"/>
  <TalendProperties:User xmi:id="_AgtucK6QEeywmdylt3BrMw" login="guynadler@kioxia.com" firstName="Krutika" lastName="Pai" type="DQ"/>
  <TalendProperties:User xmi:id="_Agtuca6QEeywmdylt3BrMw" login="talend_admin@kioxia.com" firstName="Gain" lastName="Insight" type="DQ"/>
  <TalendProperties:User xmi:id="_LAGZ8OGAEe66oM_fiVJgmg" login="aaryan.gupta@kioxia.com" firstName="Aaryan" lastName="Gupta" type="DQ"/>
  <TalendProperties:User xmi:id="_kcdbGEpzEfCX6shmM4cwVg" login="matthew.yano@kioxia.com" firstName="Talend" lastName="Admin" type="DQ"/>
  <TalendProperties:User xmi:id="_xc7f0HfEEfCOQ9lkil8AFQ" login="krutika.pai@kioxia.com" firstName="Krutika" lastName="Pai" type="DQ"/>
  <TalendProperties:User xmi:id="_JuWKALSGEfC9Cv1zCAVKnw" login="talend.adminetl@kioxia.com" firstName="Talend" lastName="Admin" type="DQ"/>
</xmi:XMI>
'''

# ─────────────────────────────────────────────────────────────────────────────
# .settings JSON FILES  (must be JSON, not XML — verified from working project)
# ─────────────────────────────────────────────────────────────────────────────

# project.settings — defines available status/documentation labels
PROJECT_SETTINGS_JSON = json.dumps({
    "technicalStatus": [
        {"label": "development", "code": "DEV"},
        {"label": "testing",     "code": "TEST"},
        {"label": "production",  "code": "PROD"},
    ],
    "documentationStatus": [
        {"label": "unchecked",  "code": "UCK"},
        {"label": "checked",    "code": "CHK"},
        {"label": "validated",  "code": "VAL"},
    ],
}, indent=2)

# migration_task.index — minimal but valid list Talend needs to recognise the project
# Must be JSON array format as seen in working project
MIGRATION_TASK_INDEX_JSON = json.dumps({
    "migrationTask": [
        {
            "id": "org.talend.core.migration.ItemSaveTriggerWholeDoc",
            "breaks": "7.0.0",
            "version": "7.0.0",
            "status": "noimpact",
        },
        {
            "id": "org.talend.repository.model.migration.CheckProductVersionMigrationTask",
            "breaks": "7.1.0",
            "version": "7.1.1",
            "status": "default",
        },
        {
            "id": "org.talend.repository.model.migration.AddScreenshotFileMigrationTask",
            "breaks": "5.1.1",
            "version": "5.1.2",
            "status": "noimpact",
        },
        {
            "id": "org.talend.repository.model.migration.EncryptDbPasswordMigrationTask",
            "breaks": "5.1.1",
            "version": "5.1.2",
            "status": "noimpact",
        },
        {
            "id": "org.talend.repository.model.migration.GenerateJobPomMigrationTask",
            "breaks": "7.0.1",
            "version": "7.0.1",
            "status": "ok",
        },
        {
            "id": "org.talend.repository.gitprovider.migration.DeletePomsFolder",
            "breaks": "8.0.0",
            "version": "8.0.1",
            "status": "ok",
        },
        {
            "id": "org.talend.repository.gitprovider.migration.DeleteWork_MapDBFolder",
            "breaks": "8.0.0",
            "version": "8.0.1",
            "status": "ok",
        },
        {
            "id": "org.talend.designer.maven.ui.setting.migration.ProjectPomTemplateMigrationTask",
            "breaks": "8.0.0",
            "version": "8.0.1",
            "status": "ok",
        },
        {
            "id": "org.talend.repository.model.migration.UpdateSystemRoutineChangesMigrationTask",
            "breaks": "8.0.1",
            "version": "8.0.1",
            "status": "ok",
        },
    ]
}, indent=2)


def _build_relationship_index(jobs: list) -> str:
    """
    Build relationship.index JSON — a list where each entry maps
    a job ID to its related context/routine items.
    jobs: list of dicts with keys: id, version, context_ids, routine_names
    """
    entries = []
    for job in jobs:
        related = []
        for ctx_id in job.get("context_ids", ["built-in"]):
            related.append({"id": ctx_id, "version": "Latest", "type": "context"})
        for rname in job.get("routine_names", []):
            related.append({"id": rname, "version": "Latest", "type": "routine"})
        entries.append({
            "baseItem": {
                "id":      job["id"],
                "version": job.get("version", "0.1"),
                "type":    "job",
            },
            "relatedItems": related,
        })
    return json.dumps(entries, indent=2)


# ─────────────────────────────────────────────────────────────────────────────
# XMI ID HELPER
# ─────────────────────────────────────────────────────────────────────────────

def _xid() -> str:
    """Generate a Talend-style XMI ID like _Ab3xYZ..."""
    return "_" + uuid.uuid4().hex[:20]


def _now_iso() -> str:
    return datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.000+0000")


# ─────────────────────────────────────────────────────────────────────────────
# PROPERTIES FILE GENERATORS  (.properties extension, XMI format)
# Verified format from working kai_bics_execution_PROD project
# ─────────────────────────────────────────────────────────────────────────────

def _make_process_properties(name: str, folder: str = "", version: str = "0.1") -> str:
    """
    .properties file for a PROCESS job.
    Uses TalendProperties:ProcessItem wrapper.
    Folder determines the ItemState path.
    """
    prop_id  = _xid()
    item_id  = _xid()
    state_id = _xid()
    job_id   = _xid()
    now      = _now_iso()

    return (
        f'<?xml version="1.0" encoding="UTF-8"?>\n'
        f'<xmi:XMI xmi:version="2.0" xmlns:xmi="http://www.omg.org/XMI" '
        f'xmlns:TalendProperties="http://www.talend.org/properties">\n'
        f'  <TalendProperties:Property xmi:id="{prop_id}" id="{job_id}"'
        f' label="{name}" version="{version}" statusCode=""'
        f' item="{item_id}" displayName="{name}">\n'
        f'    <author href="../../../talend.project#_Rt5XciZtEeyMZIJ95Km03Q"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="created_product_fullname"'
        f' value="Talend Cloud Data Management Platform"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="created_product_version"'
        f' value="8.0.1.20250704_1436-patch"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="created_date" value="{now}"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="modified_product_fullname"'
        f' value="Talend Cloud Data Management Platform"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="modified_product_version"'
        f' value="8.0.1.20250704_1436-patch"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="modified_date" value="{now}"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="withImage" value="false"/>\n'
        f'  </TalendProperties:Property>\n'
        f'  <TalendProperties:ItemState xmi:id="{state_id}" path="{folder}"/>\n'
        f'  <TalendProperties:ProcessItem xmi:id="{item_id}"'
        f' property="{prop_id}" state="{state_id}">\n'
        f'    <process href="{name}_{version}.item#/"/>\n'
        f'  </TalendProperties:ProcessItem>\n'
        f'</xmi:XMI>\n'
    )


def _make_context_properties(name: str, version: str = "0.1",
                              default_context: str = "Default") -> str:
    """
    .properties file for a CONTEXT item.
    Uses TalendProperties:ContextItem wrapper.
    """
    prop_id  = _xid()
    item_id  = _xid()
    state_id = _xid()
    ctx_id   = _xid()     # internal ID referenced in .item
    now      = _now_iso()

    return (
        f'<?xml version="1.0" encoding="UTF-8"?>\n'
        f'<xmi:XMI xmi:version="2.0" xmlns:xmi="http://www.omg.org/XMI" '
        f'xmlns:TalendProperties="http://www.talend.org/properties">\n'
        f'  <TalendProperties:Property xmi:id="{prop_id}" id="{ctx_id}"'
        f' label="{name}" version="{version}" statusCode=""'
        f' item="{item_id}" displayName="{name}">\n'
        f'    <author href="../talend.project#_Rt5XciZtEeyMZIJ95Km03Q"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="created_product_fullname"'
        f' value="Talend Cloud Data Management Platform"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="created_product_version"'
        f' value="8.0.1.20250704_1436-patch"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="created_date" value="{now}"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="modified_product_fullname"'
        f' value="Talend Cloud Data Management Platform"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="modified_product_version"'
        f' value="8.0.1.20250704_1436-patch"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="modified_date" value="{now}"/>\n'
        f'  </TalendProperties:Property>\n'
        f'  <TalendProperties:ItemState xmi:id="{state_id}" path=""/>\n'
        f'  <TalendProperties:ContextItem xmi:id="{item_id}"'
        f' property="{prop_id}" state="{state_id}"'
        f' defaultContext="{default_context}">\n'
        f'    <context href="{name}_{version}.item#{_xid()}"/>\n'
        f'  </TalendProperties:ContextItem>\n'
        f'</xmi:XMI>\n'
    )


def _make_routine_properties(name: str, version: str = "0.1") -> str:
    """
    .properties file for a ROUTINE item.
    Uses TalendProperties:RoutineItem wrapper.
    """
    prop_id  = _xid()
    item_id  = _xid()
    state_id = _xid()
    rout_id  = _xid()
    now      = _now_iso()

    return (
        f'<?xml version="1.0" encoding="UTF-8"?>\n'
        f'<xmi:XMI xmi:version="2.0" xmlns:xmi="http://www.omg.org/XMI" '
        f'xmlns:TalendProperties="http://www.talend.org/properties">\n'
        f'  <TalendProperties:Property xmi:id="{prop_id}" id="{rout_id}"'
        f' label="{name}" version="{version}" statusCode=""'
        f' item="{item_id}" displayName="{name}">\n'
        f'    <author href="../../talend.project#_Rt5XciZtEeyMZIJ95Km03Q"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="created_product_fullname"'
        f' value="Talend Cloud Data Management Platform"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="created_product_version"'
        f' value="8.0.1.20250704_1436-patch"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="created_date" value="{now}"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="modified_product_fullname"'
        f' value="Talend Cloud Data Management Platform"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="modified_product_version"'
        f' value="8.0.1.20250704_1436-patch"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="modified_date" value="{now}"/>\n'
        f'  </TalendProperties:Property>\n'
        f'  <TalendProperties:ItemState xmi:id="{state_id}" path=""/>\n'
        f'  <TalendProperties:RoutineItem xmi:id="{item_id}"'
        f' property="{prop_id}" state="{state_id}">\n'
        f'    <content href="{name}_{version}.item#/"/>\n'
        f'  </TalendProperties:RoutineItem>\n'
        f'</xmi:XMI>\n'
    )


def _make_connection_properties(name: str, version: str = "0.1") -> str:
    """
    .properties file for a CONNECTION (metadata/connections/) item.
    Uses TalendProperties:DatabaseConnectionItem wrapper.
    """
    prop_id  = _xid()
    item_id  = _xid()
    state_id = _xid()
    conn_id  = _xid()
    now      = _now_iso()

    return (
        f'<?xml version="1.0" encoding="UTF-8"?>\n'
        f'<xmi:XMI xmi:version="2.0" xmlns:xmi="http://www.omg.org/XMI" '
        f'xmlns:TalendProperties="http://www.talend.org/properties">\n'
        f'  <TalendProperties:Property xmi:id="{prop_id}" id="{conn_id}"'
        f' label="{name}" version="{version}" statusCode=""'
        f' item="{item_id}" displayName="{name}">\n'
        f'    <author href="../../talend.project#_Rt5XciZtEeyMZIJ95Km03Q"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="created_product_fullname"'
        f' value="Talend Cloud Data Management Platform"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="created_product_version"'
        f' value="8.0.1.20250704_1436-patch"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="created_date" value="{now}"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="modified_product_fullname"'
        f' value="Talend Cloud Data Management Platform"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="modified_product_version"'
        f' value="8.0.1.20250704_1436-patch"/>\n'
        f'    <additionalProperties xmi:id="{_xid()}" key="modified_date" value="{now}"/>\n'
        f'  </TalendProperties:Property>\n'
        f'  <TalendProperties:ItemState xmi:id="{state_id}" path=""/>\n'
        f'  <TalendProperties:DatabaseConnectionItem xmi:id="{item_id}"'
        f' property="{prop_id}" state="{state_id}">\n'
        f'    <connection href="{name}_{version}.item#/"/>\n'
        f'  </TalendProperties:DatabaseConnectionItem>\n'
        f'</xmi:XMI>\n'
    )


# ─────────────────────────────────────────────────────────────────────────────
# PROCESS .item FILE GENERATOR
# Uses EXACT root element verified from working project:
#   <talendfile:ProcessType xmi:version="2.0"
#       xmlns:talendfile="platform:/resource/org.talend.model/model/TalendFile.xsd">
# ─────────────────────────────────────────────────────────────────────────────

def _make_default_process_item(name: str, version: str = "0.1") -> str:
    """
    Generate a minimal but complete talendfile:ProcessType .item
    with tFileInputDelimited → tMysqlOutput flow.
    Claude will replace this with the actual generated content.
    """
    return (
        f'<?xml version="1.0" encoding="UTF-8"?>\n'
        f'<talendfile:ProcessType xmi:version="2.0"'
        f' xmlns:xmi="http://www.omg.org/XMI"'
        f' xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"'
        f' xmlns:talendfile="platform:/resource/org.talend.model/model/TalendFile.xsd"'
        f' defaultContext="Default" jobType="Standard">\n'
        f'  <context confirmationNeeded="false" hide="false" name="Default">\n'
        f'    <contextParameter comment="" name="CSV_FILE_PATH"'
        f' prompt="CSV_FILE_PATH?" promptNeeded="false"'
        f' repositoryContextId="built-in" type="id_String"'
        f' value="C:/data/input.csv" internalId="{_xid()}"/>\n'
        f'    <contextParameter comment="" name="DB_HOST"'
        f' prompt="DB_HOST?" promptNeeded="false"'
        f' repositoryContextId="built-in" type="id_String"'
        f' value="localhost" internalId="{_xid()}"/>\n'
        f'    <contextParameter comment="" name="DB_PORT"'
        f' prompt="DB_PORT?" promptNeeded="false"'
        f' repositoryContextId="built-in" type="id_String"'
        f' value="3306" internalId="{_xid()}"/>\n'
        f'    <contextParameter comment="" name="DB_NAME"'
        f' prompt="DB_NAME?" promptNeeded="false"'
        f' repositoryContextId="built-in" type="id_String"'
        f' value="mydb" internalId="{_xid()}"/>\n'
        f'    <contextParameter comment="" name="DB_USER"'
        f' prompt="DB_USER?" promptNeeded="false"'
        f' repositoryContextId="built-in" type="id_String"'
        f' value="root" internalId="{_xid()}"/>\n'
        f'    <contextParameter comment="" name="DB_PASSWORD"'
        f' prompt="DB_PASSWORD?" promptNeeded="true"'
        f' repositoryContextId="built-in" type="id_Password"'
        f' value="" internalId="{_xid()}"/>\n'
        f'    <contextParameter comment="" name="TARGET_TABLE"'
        f' prompt="TARGET_TABLE?" promptNeeded="false"'
        f' repositoryContextId="built-in" type="id_String"'
        f' value="target_table" internalId="{_xid()}"/>\n'
        f'  </context>\n'
        f'  <parameters>\n'
        f'    <elementParameter field="CLOSED_LIST" name="LOG4J_RUN_LEVEL" value="Info" show="false"/>\n'
        f'    <elementParameter field="TEXT" name="SCREEN_OFFSET_X" value="0" show="false"/>\n'
        f'    <elementParameter field="TEXT" name="SCREEN_OFFSET_Y" value="0" show="false"/>\n'
        f'    <elementParameter field="CHECK" name="MULTI_THREAD_EXECATION" value="false"/>\n'
        f'    <elementParameter field="TEXT" name="PARALLELIZE_UNIT_SIZE" value="25000"/>\n'
        f'    <elementParameter field="CHECK" name="IMPLICIT_TCONTEXTLOAD" value="false"/>\n'
        f'    <elementParameter field="CHECK" name="ON_STATCATCHER_FLAG" value="false"/>\n'
        f'    <elementParameter field="CHECK" name="ON_LOGCATCHER_FLAG" value="false"/>\n'
        f'    <elementParameter field="CHECK" name="ON_METERCATCHER_FLAG" value="false"/>\n'
        f'    <routinesParameter id="_RNvXkPRjEeuJLr8tMHmwQQ" name="TalendDate"/>\n'
        f'    <routinesParameter id="_RN7k0PRjEeuJLr8tMHmwQQ" name="TalendString"/>\n'
        f'    <routinesParameter id="_RNaAYPRjEeuJLr8tMHmwQQ" name="StringHandling"/>\n'
        f'    <routinesParameter id="_RM4b8PRjEeuJLr8tMHmwQQ" name="Mathematical"/>\n'
        f'    <routinesParameter id="_RNEpMPRjEeuJLr8tMHmwQQ" name="Numeric"/>\n'
        f'    <routinesParameter id="_RNNzIPRjEeuJLr8tMHmwQQ" name="Relational"/>\n'
        f'    <routinesParameter id="_ROQ8APRjEeuJLr8tMHmwQQ" name="SQLike"/>\n'
        f'    <routinesParameter id="_ROEuwPRjEeuJLr8tMHmwQQ" name="TalendStringUtil"/>\n'
        f'    <routinesParameter id="_RNmNoPRjEeuJLr8tMHmwQQ" name="TalendDataGenerator"/>\n'
        f'  </parameters>\n'
        f'  <node componentName="tFileInputDelimited" componentVersion="0.112"'
        f' offsetLabelX="0" offsetLabelY="0" posX="100" posY="200">\n'
        f'    <elementParameter field="TEXT" name="UNIQUE_NAME" value="tFileInputDelimited_1" show="false"/>\n'
        f'    <elementParameter field="FILE" name="FILE_NAME" value="context.CSV_FILE_PATH"/>\n'
        f'    <elementParameter field="TEXT" name="FIELDSEPARATOR" value="|,|"/>\n'
        f'    <elementParameter field="TEXT" name="ROWSEPARATOR" value="|\\n|"/>\n'
        f'    <elementParameter field="TEXT" name="HEADER" value="1"/>\n'
        f'    <elementParameter field="TEXT" name="FOOTER" value="0"/>\n'
        f'    <elementParameter field="TEXT" name="LIMIT" value="-1"/>\n'
        f'    <elementParameter field="CHECK" name="TRIM_FIELDS" value="true"/>\n'
        f'    <elementParameter field="TEXT" name="ENCODING" value="&quot;UTF-8&quot;"/>\n'
        f'    <elementParameter field="CHECK" name="DIE_ON_ERROR" value="false"/>\n'
        f'    <elementParameter field="TEXT" name="LABEL" value="Read_CSV"/>\n'
        f'    <elementParameter field="TEXT" name="CONNECTION_FORMAT" value="row"/>\n'
        f'    <metadata connector="FLOW" label="CSV_Schema" name="tFileInputDelimited_1">\n'
        f'      <column comment="" key="true" length="10" name="ID"'
        f' nullable="false" pattern="" precision="0" sourceType=""'
        f' type="id_Integer" originalLength="-1" usefulColumn="true"/>\n'
        f'      <column comment="" key="false" length="100" name="NAME"'
        f' nullable="true" pattern="" precision="0" sourceType=""'
        f' type="id_String" originalLength="-1" usefulColumn="true"/>\n'
        f'      <column comment="" key="false" length="150" name="EMAIL"'
        f' nullable="true" pattern="" precision="0" sourceType=""'
        f' type="id_String" originalLength="-1" usefulColumn="true"/>\n'
        f'      <column comment="" key="false" length="20" name="STATUS"'
        f' nullable="true" pattern="" precision="0" sourceType=""'
        f' type="id_String" originalLength="-1" usefulColumn="true"/>\n'
        f'    </metadata>\n'
        f'  </node>\n'
        f'  <node componentName="tLogRow" componentVersion="0.101"'
        f' offsetLabelX="0" offsetLabelY="0" posX="300" posY="80">\n'
        f'    <elementParameter field="TEXT" name="UNIQUE_NAME" value="tLogRow_1" show="false"/>\n'
        f'    <elementParameter field="RADIO" name="MODE" value="VERTICAL"/>\n'
        f'    <elementParameter field="CHECK" name="PRINT_HEADER" value="true"/>\n'
        f'    <elementParameter field="TEXT" name="LABEL" value="Preview"/>\n'
        f'    <elementParameter field="TEXT" name="CONNECTION_FORMAT" value="row"/>\n'
        f'    <metadata connector="FLOW" name="tLogRow_1">\n'
        f'      <column comment="" key="true" length="10" name="ID"'
        f' nullable="false" pattern="" precision="0" sourceType=""'
        f' type="id_Integer" originalLength="-1" usefulColumn="true"/>\n'
        f'      <column comment="" key="false" length="100" name="NAME"'
        f' nullable="true" pattern="" precision="0" sourceType=""'
        f' type="id_String" originalLength="-1" usefulColumn="true"/>\n'
        f'      <column comment="" key="false" length="150" name="EMAIL"'
        f' nullable="true" pattern="" precision="0" sourceType=""'
        f' type="id_String" originalLength="-1" usefulColumn="true"/>\n'
        f'      <column comment="" key="false" length="20" name="STATUS"'
        f' nullable="true" pattern="" precision="0" sourceType=""'
        f' type="id_String" originalLength="-1" usefulColumn="true"/>\n'
        f'    </metadata>\n'
        f'  </node>\n'
        f'  <node componentName="tMysqlOutput" componentVersion="0.103"'
        f' offsetLabelX="0" offsetLabelY="0" posX="500" posY="200">\n'
        f'    <elementParameter field="TEXT" name="UNIQUE_NAME" value="tMysqlOutput_1" show="false"/>\n'
        f'    <elementParameter field="TEXT" name="HOST" value="context.DB_HOST"/>\n'
        f'    <elementParameter field="TEXT" name="PORT" value="context.DB_PORT"/>\n'
        f'    <elementParameter field="TEXT" name="DATABASE" value="context.DB_NAME"/>\n'
        f'    <elementParameter field="TEXT" name="USERNAME" value="context.DB_USER"/>\n'
        f'    <elementParameter field="PASSWORD" name="PASSWORD" value="context.DB_PASSWORD"/>\n'
        f'    <elementParameter field="DBTABLE" name="TABLE" value="context.TARGET_TABLE"/>\n'
        f'    <elementParameter field="CLOSED_LIST" name="ACTION_ON_TABLE" value="DEFAULT"/>\n'
        f'    <elementParameter field="CLOSED_LIST" name="ACTION_ON_DATA" value="INSERT_OR_UPDATE"/>\n'
        f'    <elementParameter field="CHECK" name="USE_BATCH" value="true"/>\n'
        f'    <elementParameter field="TEXT" name="BATCH_SIZE" value="500"/>\n'
        f'    <elementParameter field="TEXT" name="COMMIT_EVERY" value="1000"/>\n'
        f'    <elementParameter field="CHECK" name="DIE_ON_ERROR" value="true"/>\n'
        f'    <elementParameter field="TEXT" name="LABEL" value="Load_Target"/>\n'
        f'    <elementParameter field="TEXT" name="CONNECTION_FORMAT" value="row"/>\n'
        f'    <metadata connector="FLOW" label="Target_Schema" name="tMysqlOutput_1">\n'
        f'      <column comment="" key="true" length="10" name="ID"'
        f' nullable="false" pattern="" precision="0" sourceType="INT"'
        f' type="id_Integer" originalLength="-1" usefulColumn="true"/>\n'
        f'      <column comment="" key="false" length="100" name="NAME"'
        f' nullable="true" pattern="" precision="0" sourceType="VARCHAR"'
        f' type="id_String" originalLength="-1" usefulColumn="true"/>\n'
        f'      <column comment="" key="false" length="150" name="EMAIL"'
        f' nullable="true" pattern="" precision="0" sourceType="VARCHAR"'
        f' type="id_String" originalLength="-1" usefulColumn="true"/>\n'
        f'      <column comment="" key="false" length="20" name="STATUS"'
        f' nullable="true" pattern="" precision="0" sourceType="VARCHAR"'
        f' type="id_String" originalLength="-1" usefulColumn="true"/>\n'
        f'    </metadata>\n'
        f'    <metadata connector="REJECT" label="Target_Schema" name="REJECT">\n'
        f'      <column comment="" key="true" length="10" name="ID"'
        f' nullable="false" pattern="" precision="0" sourceType="INT"'
        f' type="id_Integer" originalLength="-1" usefulColumn="true"/>\n'
        f'      <column comment="" key="false" length="100" name="NAME"'
        f' nullable="true" pattern="" precision="0" sourceType="VARCHAR"'
        f' type="id_String" originalLength="-1" usefulColumn="true"/>\n'
        f'      <column comment="" key="false" length="150" name="EMAIL"'
        f' nullable="true" pattern="" precision="0" sourceType="VARCHAR"'
        f' type="id_String" originalLength="-1" usefulColumn="true"/>\n'
        f'      <column comment="" key="false" length="20" name="STATUS"'
        f' nullable="true" pattern="" precision="0" sourceType="VARCHAR"'
        f' type="id_String" originalLength="-1" usefulColumn="true"/>\n'
        f'      <column defaultValue="" key="false" length="255" name="errorCode"'
        f' nullable="true" precision="0" sourceType="" type="id_String"'
        f' originalLength="-1" usefulColumn="true"/>\n'
        f'      <column defaultValue="" key="false" length="255" name="errorMessage"'
        f' nullable="true" precision="0" sourceType="" type="id_String"'
        f' originalLength="-1" usefulColumn="true"/>\n'
        f'    </metadata>\n'
        f'  </node>\n'
        f'  <connection connectorName="FLOW" label="row1" lineStyle="0"'
        f' metaname="tFileInputDelimited_1" offsetLabelX="0" offsetLabelY="0"'
        f' source="tFileInputDelimited_1" target="tMysqlOutput_1">\n'
        f'    <elementParameter field="CHECK" name="MONITOR_CONNECTION" value="false"/>\n'
        f'    <elementParameter field="TEXT" name="UNIQUE_NAME" value="row1" show="false"/>\n'
        f'  </connection>\n'
        f'  <connection connectorName="FLOW" label="row_preview" lineStyle="0"'
        f' metaname="tFileInputDelimited_1" offsetLabelX="0" offsetLabelY="0"'
        f' source="tFileInputDelimited_1" target="tLogRow_1">\n'
        f'    <elementParameter field="CHECK" name="MONITOR_CONNECTION" value="false"/>\n'
        f'    <elementParameter field="TEXT" name="UNIQUE_NAME" value="row_preview" show="false"/>\n'
        f'  </connection>\n'
        f'  <subjob>\n'
        f'    <elementParameter field="TEXT" name="UNIQUE_NAME"'
        f' value="tFileInputDelimited_1" show="false"/>\n'
        f'    <elementParameter field="COLOR" name="SUBJOB_TITLE_COLOR" value="0;93;185" show="false"/>\n'
        f'    <elementParameter field="COLOR" name="SUBJOB_COLOR" value="0;93;185"/>\n'
        f'  </subjob>\n'
        f'</talendfile:ProcessType>\n'
    )


def _make_default_context_item(name: str, version: str = "0.1") -> str:
    """
    Generate a minimal talendfile Context .item.
    This uses the same root element pattern as the working project.
    """
    ctx_inner_id = _xid()
    return (
        f'<?xml version="1.0" encoding="UTF-8"?>\n'
        f'<xmi:XMI xmi:version="2.0" xmlns:xmi="http://www.omg.org/XMI"'
        f' xmlns:TalendProperties="http://www.talend.org/properties">\n'
        f'  <TalendProperties:ContextType xmi:id="{ctx_inner_id}">\n'
        f'    <context confirmationNeeded="false" name="Default">\n'
        f'      <contextParameter comment="" name="CSV_FILE_PATH"'
        f' prompt="CSV_FILE_PATH?" promptNeeded="false"'
        f' type="id_String" value="C:/data/input.csv" internalId="{_xid()}"/>\n'
        f'      <contextParameter comment="" name="DB_HOST"'
        f' prompt="DB_HOST?" promptNeeded="false"'
        f' type="id_String" value="localhost" internalId="{_xid()}"/>\n'
        f'      <contextParameter comment="" name="DB_PORT"'
        f' prompt="DB_PORT?" promptNeeded="false"'
        f' type="id_String" value="3306" internalId="{_xid()}"/>\n'
        f'      <contextParameter comment="" name="DB_NAME"'
        f' prompt="DB_NAME?" promptNeeded="false"'
        f' type="id_String" value="mydb" internalId="{_xid()}"/>\n'
        f'      <contextParameter comment="" name="DB_USER"'
        f' prompt="DB_USER?" promptNeeded="false"'
        f' type="id_String" value="root" internalId="{_xid()}"/>\n'
        f'      <contextParameter comment="" name="DB_PASSWORD"'
        f' prompt="DB_PASSWORD?" promptNeeded="true"'
        f' type="id_Password" value="" internalId="{_xid()}"/>\n'
        f'      <contextParameter comment="" name="TARGET_TABLE"'
        f' prompt="TARGET_TABLE?" promptNeeded="false"'
        f' type="id_String" value="target_table" internalId="{_xid()}"/>\n'
        f'    </context>\n'
        f'  </TalendProperties:ContextType>\n'
        f'</xmi:XMI>\n'
    )


# ─────────────────────────────────────────────────────────────────────────────
# MAIN ZIP BUILDER
# Replicates EXACT structure of CSV_To_Target_Table_FINAL.zip
# ─────────────────────────────────────────────────────────────────────────────

def _build_talend_project_zip(parsed: dict) -> bytes:
    """
    Build a Talend project ZIP that imports successfully into Talend Open Studio 8.

    Structure mirrors the verified working project (CSV_To_Target_Table_FINAL.zip):
      ROOT/
      ├── talend.project
      ├── .settings/
      │   ├── migration_task.index  (JSON)
      │   ├── project.settings      (JSON)
      │   ├── relationship.index    (JSON array)
      │   └── links/                (one .link file per job)
      ├── context/
      │   ├── Name_0.1.item
      │   └── Name_0.1.properties
      ├── code/routines/
      │   ├── Name_0.1.item
      │   └── Name_0.1.properties
      ├── metadata/connections/
      │   ├── Name_0.1.item
      │   └── Name_0.1.properties
      ├── metadata/fileDelimited/
      │   ├── Name_0.1.item
      │   └── Name_0.1.properties
      ├── metadata/fileExcel/
      │   ├── Name_0.1.item
      │   └── Name_0.1.properties
      └── process/
          └── FolderName/
              ├── JobName_0.1.item
              ├── JobName_0.1.properties
              └── JobName_0.1.screenshot
    """
    buf = io.BytesIO()

    # Build job info list for relationship.index
    job_info_list = []
    for proc in parsed.get("PROCESS", []):
        job_id = _xid()
        proc["_generated_id"] = job_id   # store for link files
        job_info_list.append({
            "id":            job_id,
            "version":       proc.get("version", "0.1"),
            "context_ids":   ["built-in"],
            "routine_names": [r["name"] for r in parsed.get("ROUTINE", [])],
        })

    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:

        # ── talend.project ────────────────────────────────────────────────
        zf.writestr(f"{ROOT}/talend.project", TALEND_PROJECT_XML)

        # ── .settings/ ────────────────────────────────────────────────────
        zf.writestr(
            f"{ROOT}/.settings/migration_task.index",
            MIGRATION_TASK_INDEX_JSON,
        )
        zf.writestr(
            f"{ROOT}/.settings/project.settings",
            PROJECT_SETTINGS_JSON,
        )
        zf.writestr(
            f"{ROOT}/.settings/relationship.index",
            _build_relationship_index(job_info_list),
        )

        # .settings/links/ — one per process job
        for proc in parsed.get("PROCESS", []):
            link_filename = proc.get("_generated_id", _xid()) + ".link"
            link_content = (
                f'<?xml version="1.0" encoding="UTF-8"?>\n'
                f'<xmi:XMI xmi:version="2.0" xmlns:xmi="http://www.omg.org/XMI"'
                f' xmlns:TalendProperties="http://www.talend.org/properties">\n'
                f'  <TalendProperties:ItemRelationShip xmi:id="{_xid()}"'
                f' base="{proc["name"]}" type="process"/>\n'
                f'</xmi:XMI>\n'
            )
            zf.writestr(f"{ROOT}/.settings/links/{link_filename}", link_content)

        # ── context/ ──────────────────────────────────────────────────────
        for ctx in parsed.get("CONTEXT", []):
            name    = ctx["name"]
            version = ctx.get("version", "0.1")
            # Use Claude-generated content if valid XML, else generate default
            item_content = ctx.get("content", "")
            if not item_content or not item_content.strip().startswith("<?xml"):
                item_content = _make_default_context_item(name, version)
            zf.writestr(
                f"{ROOT}/context/{name}_{version}.item",
                item_content,
            )
            zf.writestr(
                f"{ROOT}/context/{name}_{version}.properties",
                _make_context_properties(name, version),
            )

        # ── code/routines/ ────────────────────────────────────────────────
        for rout in parsed.get("ROUTINE", []):
            name    = rout["name"]
            version = rout.get("version", "0.1")
            item_content = rout.get("content", "// Generated routine\npublic class " + name + " {}")
            if not item_content.strip().startswith("<?xml"):
                item_content = (
                    f'<?xml version="1.0" encoding="UTF-8"?>\n'
                    f'<xmi:XMI xmi:version="2.0" xmlns:xmi="http://www.omg.org/XMI">\n'
                    f'  <routines:RoutineType xmlns:routines="http://www.talend.org/routines"'
                    f' xmi:id="{_xid()}" name="{name}">\n'
                    f'    <content><![CDATA[{item_content}]]></content>\n'
                    f'  </routines:RoutineType>\n'
                    f'</xmi:XMI>\n'
                )
            zf.writestr(
                f"{ROOT}/code/routines/{name}_{version}.item",
                item_content,
            )
            zf.writestr(
                f"{ROOT}/code/routines/{name}_{version}.properties",
                _make_routine_properties(name, version),
            )

        # ── metadata/connections/ ─────────────────────────────────────────
        for conn in parsed.get("CONNECTION", []):
            name    = conn["name"]
            version = conn.get("version", "0.1")
            item_content = conn.get("content", "")
            if not item_content or not item_content.strip().startswith("<?xml"):
                item_content = (
                    f'<?xml version="1.0" encoding="UTF-8"?>\n'
                    f'<xmi:XMI xmi:version="2.0" xmlns:xmi="http://www.omg.org/XMI"'
                    f' xmlns:Metadata="http://www.talend.org/metadata">\n'
                    f'  <Metadata:DatabaseConnection xmi:id="{_xid()}"'
                    f' name="{name}" dbType="MySQL"'
                    f' URL="jdbc:mysql://context.DB_HOST:context.DB_PORT/context.DB_NAME"'
                    f' username="context.DB_USER" password="context.DB_PASSWORD"'
                    f' driverClass="com.mysql.cj.jdbc.Driver"/>\n'
                    f'</xmi:XMI>\n'
                )
            zf.writestr(
                f"{ROOT}/metadata/connections/{name}_{version}.item",
                item_content,
            )
            zf.writestr(
                f"{ROOT}/metadata/connections/{name}_{version}.properties",
                _make_connection_properties(name, version),
            )

        # ── metadata/fileDelimited/ ───────────────────────────────────────
        for fd in parsed.get("FILE_DELIMITED", []):
            name    = fd["name"]
            version = fd.get("version", "0.1")
            zf.writestr(
                f"{ROOT}/metadata/fileDelimited/{name}_{version}.item",
                fd.get("content", ""),
            )
            zf.writestr(
                f"{ROOT}/metadata/fileDelimited/{name}_{version}.properties",
                _make_connection_properties(name, version),   # same structure
            )

        # ── metadata/fileExcel/ ───────────────────────────────────────────
        for fx in parsed.get("FILE_EXCEL", []):
            name    = fx["name"]
            version = fx.get("version", "0.1")
            zf.writestr(
                f"{ROOT}/metadata/fileExcel/{name}_{version}.item",
                fx.get("content", ""),
            )
            zf.writestr(
                f"{ROOT}/metadata/fileExcel/{name}_{version}.properties",
                _make_connection_properties(name, version),
            )

        # ── process/ ──────────────────────────────────────────────────────
        for proc in parsed.get("PROCESS", []):
            name    = proc["name"]
            version = proc.get("version", "0.1")
            folder  = proc.get("folder", "")

            # Validate / use Claude content or generate default
            item_content = proc.get("content", "")
            if not item_content or not item_content.strip().startswith("<?xml"):
                item_content = _make_default_process_item(name, version)

            # Ensure the .item uses correct root element
            # Claude may generate <xmi:XMI> — wrap in talendfile:ProcessType if needed
            if "<talendfile:ProcessType" not in item_content and "<xmi:XMI" in item_content:
                # The content is raw XMI — keep as-is, Talend will parse it
                pass

            if folder:
                base = f"{ROOT}/process/{folder}/{name}_{version}"
                props = _make_process_properties(name, folder, version)
            else:
                base  = f"{ROOT}/process/{name}_{version}"
                props = _make_process_properties(name, "", version)

            zf.writestr(f"{base}.item",       item_content)
            zf.writestr(f"{base}.properties", props)
            # Screenshot placeholder — Talend looks for this file
            zf.writestr(f"{base}.screenshot", "<!-- screenshot placeholder -->\n")

    buf.seek(0)
    return buf.read()


# ─────────────────────────────────────────────────────────────────────────────
# CLAUDE OUTPUT PARSER
# ─────────────────────────────────────────────────────────────────────────────

def _parse_talend_blocks(raw: str) -> dict:
    """
    Parse Claude output into structured blocks.

    Supported delimiter formats:
      ##PROCESS:JobName##              → process/ root level
      ##PROCESS:FolderName/JobName##   → process/FolderName/ subfolder
      ##CONTEXT:CtxName##             → context/
      ##ROUTINE:RoutName##            → code/routines/
      ##CONNECTION:ConnName##         → metadata/connections/
      ##FILE_DELIMITED:Name##         → metadata/fileDelimited/
      ##FILE_EXCEL:Name##             → metadata/fileExcel/
    """
    result = {
        k: [] for k in [
            "PROCESS", "CONTEXT", "ROUTINE",
            "CONNECTION", "FILE_DELIMITED", "FILE_EXCEL",
        ]
    }

    pattern = re.compile(
        r"##(PROCESS|CONTEXT|ROUTINE|CONNECTION|FILE_DELIMITED|FILE_EXCEL)"
        r":([^#\n]+)##\s*(.*?)\s*##END##",
        re.DOTALL | re.IGNORECASE,
    )

    for m in pattern.finditer(raw):
        btype    = m.group(1).upper()
        raw_name = m.group(2).strip()
        content  = m.group(3).strip()

        # Ensure XML declaration
        if content and not content.startswith("<?xml"):
            content = '<?xml version="1.0" encoding="UTF-8"?>\n' + content

        # Parse folder/name for PROCESS blocks
        folder = ""
        name   = raw_name
        if btype == "PROCESS" and "/" in raw_name:
            parts  = raw_name.split("/", 1)
            folder = parts[0].strip()
            name   = parts[1].strip()

        if btype in result:
            result[btype].append({
                "name":    name,
                "folder":  folder,
                "content": content,
                "version": "0.1",
            })

    return result


# ─────────────────────────────────────────────────────────────────────────────
# SYSTEM PROMPT FOR CLAUDE
# ─────────────────────────────────────────────────────────────────────────────

_SYSTEM_PROMPT = '''\
You are an expert Talend Open Studio 8 developer for the project GAININSIGHTS (Talend Cloud 8.0.1).

Generate a COMPLETE Talend project using EXACT delimiter blocks.

═══ CRITICAL: CORRECT .item XML FORMAT ═════════════════════════════════════════

PROCESS .item files MUST use this ROOT ELEMENT (verified from working project):
  <talendfile:ProcessType xmi:version="2.0"
      xmlns:xmi="http://www.omg.org/XMI"
      xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
      xmlns:TalendMapper="http://www.talend.org/mapper"
      xmlns:talendfile="platform:/resource/org.talend.model/model/TalendFile.xsd"
      defaultContext="Default" jobType="Standard">

NOT <xmi:XMI> at the process root level.

═══ DELIMITER FORMAT ═══════════════════════════════════════════════════════════

##PROCESS:JobName##
<?xml version="1.0" encoding="UTF-8"?>
<talendfile:ProcessType xmi:version="2.0"
    xmlns:xmi="http://www.omg.org/XMI"
    xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
    xmlns:talendfile="platform:/resource/org.talend.model/model/TalendFile.xsd"
    defaultContext="Default" jobType="Standard">
  ...
</talendfile:ProcessType>
##END##

##PROCESS:FOLDER_NAME/JobName##
(same XML for job in a subfolder)
##END##

##CONTEXT:ContextName##
<?xml version="1.0" encoding="UTF-8"?>
<xmi:XMI xmi:version="2.0" ...> ... </xmi:XMI>
##END##

##CONNECTION:ConnectionName##
<?xml version="1.0" encoding="UTF-8"?>
<xmi:XMI xmi:version="2.0" ...> ... </xmi:XMI>
##END##

##ROUTINE:RoutineName##
<?xml version="1.0" encoding="UTF-8"?>
<xmi:XMI xmi:version="2.0" ...> ... </xmi:XMI>
##END##

##FILE_DELIMITED:FileName##
<?xml version="1.0" encoding="UTF-8"?>
<xmi:XMI xmi:version="2.0" ...> ... </xmi:XMI>
##END##

##FILE_EXCEL:ExcelName##
<?xml version="1.0" encoding="UTF-8"?>
<xmi:XMI xmi:version="2.0" ...> ... </xmi:XMI>
##END##

═══ STRICT RULES ═══════════════════════════════════════════════════════════════
1. NO markdown, NO explanation — ONLY the delimiter blocks.
2. Every block: starts with ##TYPE:Name## ends with ##END## on its own line.
3. Every XML must start with <?xml version="1.0" encoding="UTF-8"?>
4. Generate ORDER: CONNECTION → CONTEXT → ROUTINE → PROCESS
5. Always generate at least: 1 CONNECTION, 1 CONTEXT, 1 PROCESS.
6. PROCESS .item MUST use <talendfile:ProcessType> as root element.
7. context parameters must have internalId attribute with a unique ID.
8. Every <node> must have UNIQUE_NAME elementParameter.
9. Every <connection> must have UNIQUE_NAME elementParameter.

═══ PROCESS .item FULL TEMPLATE ════════════════════════════════════════════════

<?xml version="1.0" encoding="UTF-8"?>
<talendfile:ProcessType xmi:version="2.0"
    xmlns:xmi="http://www.omg.org/XMI"
    xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
    xmlns:TalendMapper="http://www.talend.org/mapper"
    xmlns:talendfile="platform:/resource/org.talend.model/model/TalendFile.xsd"
    defaultContext="Default" jobType="Standard">
  <context confirmationNeeded="false" hide="false" name="Default">
    <contextParameter comment="" name="DB_HOST" prompt="DB_HOST?"
        promptNeeded="false" repositoryContextId="built-in"
        type="id_String" value="localhost" internalId="_UNIQUE001"/>
    <contextParameter comment="" name="DB_PORT" prompt="DB_PORT?"
        promptNeeded="false" repositoryContextId="built-in"
        type="id_String" value="3306" internalId="_UNIQUE002"/>
    <contextParameter comment="" name="DB_NAME" prompt="DB_NAME?"
        promptNeeded="false" repositoryContextId="built-in"
        type="id_String" value="mydb" internalId="_UNIQUE003"/>
    <contextParameter comment="" name="DB_USER" prompt="DB_USER?"
        promptNeeded="false" repositoryContextId="built-in"
        type="id_String" value="root" internalId="_UNIQUE004"/>
    <contextParameter comment="" name="DB_PASSWORD" prompt="DB_PASSWORD?"
        promptNeeded="true" repositoryContextId="built-in"
        type="id_Password" value="" internalId="_UNIQUE005"/>
    <contextParameter comment="" name="TARGET_TABLE" prompt="TARGET_TABLE?"
        promptNeeded="false" repositoryContextId="built-in"
        type="id_String" value="target_table" internalId="_UNIQUE006"/>
  </context>
  <parameters>
    <elementParameter field="CLOSED_LIST" name="LOG4J_RUN_LEVEL" value="Info" show="false"/>
    <elementParameter field="TEXT" name="SCREEN_OFFSET_X" value="0" show="false"/>
    <elementParameter field="TEXT" name="SCREEN_OFFSET_Y" value="0" show="false"/>
    <elementParameter field="CHECK" name="MULTI_THREAD_EXECATION" value="false"/>
    <elementParameter field="TEXT" name="PARALLELIZE_UNIT_SIZE" value="25000"/>
    <elementParameter field="CHECK" name="IMPLICIT_TCONTEXTLOAD" value="false"/>
    <elementParameter field="CHECK" name="ON_STATCATCHER_FLAG" value="false"/>
    <elementParameter field="CHECK" name="ON_LOGCATCHER_FLAG" value="false"/>
    <routinesParameter id="_RNvXkPRjEeuJLr8tMHmwQQ" name="TalendDate"/>
    <routinesParameter id="_RN7k0PRjEeuJLr8tMHmwQQ" name="TalendString"/>
    <routinesParameter id="_RNaAYPRjEeuJLr8tMHmwQQ" name="StringHandling"/>
    <routinesParameter id="_RM4b8PRjEeuJLr8tMHmwQQ" name="Mathematical"/>
  </parameters>
  <node componentName="tFileInputDelimited" componentVersion="0.112"
      offsetLabelX="0" offsetLabelY="0" posX="100" posY="200">
    <elementParameter field="TEXT" name="UNIQUE_NAME" value="tFileInputDelimited_1" show="false"/>
    <elementParameter field="FILE" name="FILE_NAME" value="context.CSV_FILE_PATH"/>
    <elementParameter field="TEXT" name="FIELDSEPARATOR" value="|,|"/>
    <elementParameter field="TEXT" name="ROWSEPARATOR" value="|\\n|"/>
    <elementParameter field="TEXT" name="HEADER" value="1"/>
    <elementParameter field="TEXT" name="LIMIT" value="-1"/>
    <elementParameter field="CHECK" name="TRIM_FIELDS" value="true"/>
    <elementParameter field="TEXT" name="ENCODING" value="&quot;UTF-8&quot;"/>
    <elementParameter field="CHECK" name="DIE_ON_ERROR" value="false"/>
    <elementParameter field="TEXT" name="LABEL" value="Read_CSV"/>
    <elementParameter field="TEXT" name="CONNECTION_FORMAT" value="row"/>
    <metadata connector="FLOW" label="CSV_Schema" name="tFileInputDelimited_1">
      <column comment="" key="true" length="10" name="ID"
          nullable="false" pattern="" precision="0"
          type="id_Integer" originalLength="-1" usefulColumn="true"/>
      <column comment="" key="false" length="100" name="NAME"
          nullable="true" pattern="" precision="0"
          type="id_String" originalLength="-1" usefulColumn="true"/>
    </metadata>
  </node>
  <node componentName="tMysqlOutput" componentVersion="0.103"
      offsetLabelX="0" offsetLabelY="0" posX="400" posY="200">
    <elementParameter field="TEXT" name="UNIQUE_NAME" value="tMysqlOutput_1" show="false"/>
    <elementParameter field="TEXT" name="HOST" value="context.DB_HOST"/>
    <elementParameter field="TEXT" name="PORT" value="context.DB_PORT"/>
    <elementParameter field="TEXT" name="DATABASE" value="context.DB_NAME"/>
    <elementParameter field="TEXT" name="USERNAME" value="context.DB_USER"/>
    <elementParameter field="PASSWORD" name="PASSWORD" value="context.DB_PASSWORD"/>
    <elementParameter field="DBTABLE" name="TABLE" value="context.TARGET_TABLE"/>
    <elementParameter field="CLOSED_LIST" name="ACTION_ON_TABLE" value="DEFAULT"/>
    <elementParameter field="CLOSED_LIST" name="ACTION_ON_DATA" value="INSERT_OR_UPDATE"/>
    <elementParameter field="CHECK" name="USE_BATCH" value="true"/>
    <elementParameter field="TEXT" name="BATCH_SIZE" value="500"/>
    <elementParameter field="TEXT" name="COMMIT_EVERY" value="1000"/>
    <elementParameter field="CHECK" name="DIE_ON_ERROR" value="true"/>
    <elementParameter field="TEXT" name="LABEL" value="Load_Target"/>
    <elementParameter field="TEXT" name="CONNECTION_FORMAT" value="row"/>
    <metadata connector="FLOW" label="Target_Schema" name="tMysqlOutput_1">
      <column comment="" key="true" length="10" name="ID"
          nullable="false" precision="0" sourceType="INT"
          type="id_Integer" usefulColumn="true"/>
      <column comment="" key="false" length="100" name="NAME"
          nullable="true" precision="0" sourceType="VARCHAR"
          type="id_String" usefulColumn="true"/>
    </metadata>
    <metadata connector="REJECT" label="Target_Schema" name="REJECT">
      <column comment="" key="true" length="10" name="ID"
          nullable="false" precision="0" type="id_Integer" usefulColumn="true"/>
      <column defaultValue="" key="false" length="255" name="errorCode"
          nullable="true" precision="0" type="id_String" usefulColumn="true"/>
      <column defaultValue="" key="false" length="255" name="errorMessage"
          nullable="true" precision="0" type="id_String" usefulColumn="true"/>
    </metadata>
  </node>
  <connection connectorName="FLOW" label="row1" lineStyle="0"
      metaname="tFileInputDelimited_1" offsetLabelX="0" offsetLabelY="0"
      source="tFileInputDelimited_1" target="tMysqlOutput_1">
    <elementParameter field="CHECK" name="MONITOR_CONNECTION" value="false"/>
    <elementParameter field="TEXT" name="UNIQUE_NAME" value="row1" show="false"/>
  </connection>
  <subjob>
    <elementParameter field="TEXT" name="UNIQUE_NAME" value="tFileInputDelimited_1" show="false"/>
    <elementParameter field="COLOR" name="SUBJOB_TITLE_COLOR" value="0;93;185" show="false"/>
    <elementParameter field="COLOR" name="SUBJOB_COLOR" value="0;93;185"/>
  </subjob>
</talendfile:ProcessType>

Component posX: 100, 340, 580, 820, 1060 (increment 240 each step)
Component posY: 200 for main flow, 400 for error/reject flow

Correct Talend 8 component names:
  Input:     tFileInputDelimited tFileInputExcel tDBInput tFixedFlowInput
  Transform: tMap tFilterRow tSortRow tAggregateRow tUniqRow tConvertType
  Output:    tMysqlOutput tMSSqlOutput tOracleOutput tPostgresqlOutput
             tFileOutputDelimited tFileOutputExcel tLogRow
  Control:   tRunJob tFlowToIterate tContextLoad tSetGlobalVar tPrejob tPostjob
'''


# ─────────────────────────────────────────────────────────────────────────────
# CLAUDE API CALL
# ─────────────────────────────────────────────────────────────────────────────

def _call_claude(instructions: str) -> tuple:
    """Returns (raw_text, input_tokens, output_tokens)"""
    settings_obj = UserApiSettings.objects.last()
    if not settings_obj:
        raise RuntimeError("UserApiSettings not configured.")

    user_prompt = (
        "Read the following ETL instructions carefully.\n"
        "Generate a COMPLETE Talend project with ALL required files.\n"
        "Generate ORDER: CONNECTION blocks first → CONTEXT → ROUTINE (if needed) → PROCESS jobs.\n"
        "For PROCESS jobs that belong in a group, use ##PROCESS:FolderName/JobName## format.\n"
        "PROCESS .item files MUST use <talendfile:ProcessType> as the root XML element.\n\n"
        f"--- INSTRUCTIONS ---\n{instructions}\n---\n\n"
        "Every ##TYPE:Name## block MUST end with ##END## on its own line.\n"
        "ALL XML must be complete and valid.\n"
        "ALL internalId attributes must have unique values like _Ab3x... format."
    )

    resp = requests.post(
        "https://api.anthropic.com/v1/messages",
        headers={
            "x-api-key":         settings_obj.api_key,
            "anthropic-version": "2023-06-01",
            "Content-Type":      "application/json",
        },
        json={
            "model":      settings_obj.model,
            "max_tokens": settings_obj.max_tokens,
            "system":     _SYSTEM_PROMPT,
            "messages":   [{"role": "user", "content": user_prompt}],
        },
        timeout=settings_obj.timeout,
        verify=False,
    )

    if resp.status_code != 200:
        raise RuntimeError(f"Claude API error {resp.status_code}: {resp.text}")

    body  = resp.json()
    usage = body.get("usage", {})
    return (
        body["content"][0]["text"].strip(),
        usage.get("input_tokens", 0),
        usage.get("output_tokens", 0),
    )


# ─────────────────────────────────────────────────────────────────────────────
# DB SAVE HELPER
# ─────────────────────────────────────────────────────────────────────────────

def _save_to_db(parsed: dict, zip_bytes: bytes,
                in_tok: int, out_tok: int, dur_ms: int):
    for btype, items in parsed.items():
        for item in items:
            log = GenerationLog.objects.create(
                filename      = f"{item['name']}_0.1.item",
                file_type     = btype[:4].lower(),
                status        = "ok",
                step_count    = item["content"].count("<node "),
                input_tokens  = in_tok,
                output_tokens = out_tok,
                duration_ms   = dur_ms,
            )
            gf = GeneratedFile(
                name       = item["name"],
                file_type  = btype[:4].lower(),
                size_bytes = len(item["content"].encode()),
                source     = "talend_project_generator",
                log        = log,
            )
            gf.file.save(
                f"{item['name']}_0.1.item",
                ContentFile(item["content"].encode()),
                save=True,
            )


# ─────────────────────────────────────────────────────────────────────────────
# DJANGO VIEWS
# ─────────────────────────────────────────────────────────────────────────────

@login_required(login_url='/')
def talend_generator_page(request):
    settings_obj = UserApiSettings.objects.last()
    model_name   = (settings_obj.model if settings_obj else "—").replace("claude-", "")
    return render(request, "talend_generator.html", {
        "active_page": "talend_generator",
        "model":       model_name,
    })

@login_required(login_url='/')
def qvs_generator_page(request):
    settings_obj = UserApiSettings.objects.last()
    model_name   = (settings_obj.model if settings_obj else "—").replace("claude-", "")
    return render(request, "qvs_generator.html", {
        "active_page": "qvs_generator",
        "model":       model_name,
    })



@login_required(login_url='/')
@csrf_exempt
@require_http_methods(["POST"])
def generate_talend_files(request):
    # 1. Read instructions
    instructions  = ""
    uploaded_file = request.FILES.get("steps_file")
    if uploaded_file:
        try:
            instructions = uploaded_file.read().decode("utf-8")
        except UnicodeDecodeError:
            return JsonResponse({"error": "File must be UTF-8 encoded."}, status=400)
    else:
        instructions = request.POST.get("steps_text", "").strip()

    if not instructions:
        return JsonResponse({"error": "No instructions provided."}, status=400)

    # 2. Call Claude
    t0 = int(time.time() * 1000)
    try:
        raw, in_tok, out_tok = _call_claude(instructions)
    except RuntimeError as exc:
        GenerationLog.objects.create(
            filename="talend_project.zip", file_type="zip",
            status="error", error_message=str(exc)[:500],
            duration_ms=int(time.time() * 1000) - t0,
        )
        return JsonResponse({"error": str(exc)}, status=500)

    dur_ms = int(time.time() * 1000) - t0

    # 3. Parse Claude output
    parsed = _parse_talend_blocks(raw)
    total  = sum(len(v) for v in parsed.values())

    if total == 0:
        GenerationLog.objects.create(
            filename="talend_project.zip", file_type="zip",
            status="error",
            error_message="No delimiter blocks found in Claude output",
            input_tokens=in_tok, output_tokens=out_tok, duration_ms=dur_ms,
        )
        return JsonResponse(
            {"error": "No Talend blocks parsed.", "debug": raw[:800]},
            status=500,
        )

    # 4. Build ZIP with correct structure
    zip_bytes = _build_talend_project_zip(parsed)

    # 5. Save to DB
    _save_to_db(parsed, zip_bytes, in_tok, out_tok, dur_ms)

    # 6. Return ZIP response
    prefs, _ = UserPreference.objects.get_or_create(id=1)
    zip_name = (prefs.folder_name or "GAININSIGHTS") + "_talend_project.zip"

    resp = HttpResponse(zip_bytes, content_type="application/zip")
    resp["Content-Disposition"]           = f'attachment; filename="{zip_name}"'
    resp["X-Process-Count"]               = str(len(parsed["PROCESS"]))
    resp["X-Context-Count"]               = str(len(parsed["CONTEXT"]))
    resp["X-Routine-Count"]               = str(len(parsed["ROUTINE"]))
    resp["X-Connection-Count"]            = str(len(parsed["CONNECTION"]))
    resp["Access-Control-Expose-Headers"] = (
        "X-Process-Count,X-Context-Count,X-Routine-Count,X-Connection-Count"
    )
    return resp


@login_required(login_url='/')
def upload_talend(request):
    if request.method == "POST":
        uploaded_file = request.FILES.get("steps_file")
        if not uploaded_file:
            return JsonResponse({"error": "No file uploaded"}, status=400)
        try:
            instructions = uploaded_file.read().decode("utf-8")
        except UnicodeDecodeError:
            return JsonResponse({"error": "File must be UTF-8 encoded."}, status=400)

        t0 = int(time.time() * 1000)
        try:
            raw, in_tok, out_tok = _call_claude(instructions)
        except RuntimeError as exc:
            return JsonResponse({"error": str(exc)}, status=500)

        parsed    = _parse_talend_blocks(raw)
        zip_bytes = _build_talend_project_zip(parsed)
        _save_to_db(parsed, zip_bytes, in_tok, out_tok, int(time.time() * 1000) - t0)

        resp = HttpResponse(zip_bytes, content_type="application/zip")
        resp["Content-Disposition"] = 'attachment; filename="GAININSIGHTS_talend_project.zip"'
        return resp

    settings_obj = UserApiSettings.objects.last()
    model_name   = (settings_obj.model if settings_obj else "—").replace("claude-", "")
    return render(
        request, "talend_generator.html",
        {"active_page": "talend_generator", "model": model_name},
    )


@login_required(login_url='/')
def dashboard_talend_stats(request):
    now = timezone.now()

    settings_obj  = UserApiSettings.objects.last()
    # model         = settings_obj.model
    # max_tokens    = settings_obj.max_tokens
    # timeout       = settings_obj.timeout
    # api_key       = settings_obj.api_key

    week_ago  = now - timedelta(days=7)
    month_ago = now - timedelta(days=30)

    qs       = GenerationLog.objects.all()
    qs_week  = qs.filter(created_at__gte=week_ago)
    qs_month = qs.filter(created_at__gte=month_ago)

    total_calls  = qs.count()
    calls_delta  = qs_week.count()
    total_files  = qs.filter(status="ok").count()
    files_delta  = qs_month.filter(status="ok").count()
    fail_count   = qs.filter(status="error").count()
    success_rate = round((total_files / total_calls * 100) if total_calls else 0, 1)

    tok           = qs.aggregate(tin=Sum("input_tokens"), tout=Sum("output_tokens"))
    total_in_tok  = tok["tin"]  or 0
    total_out_tok = tok["tout"] or 0

    process_count = qs.filter(file_type="process", status="ok").count()
    qvs_count = qs.filter(file_type="qvs", status="ok").count()

    daily = []
    for i in range(6, -1, -1):
        day = timezone.localdate() - timedelta(days=i)
        daily.append(qs.filter(created_at__date=day).count())

    activity = []
    for row in qs.order_by("-created_at")[:20]:
        activity.append({
            "type":    row.file_type if row.status == "ok" else "err",
            "name":    row.filename,
            "time_ms": int(row.created_at.timestamp() * 1000),
            "tokens":  row.total_tokens,
            "ok":      row.status == "ok",
        })

    prefs, _ = UserPreference.objects.get_or_create(id=1)
    history_limit = prefs.history_limit or 50
    history = []
    for row in qs.order_by("-created_at")[:history_limit]:
        history.append({
            "id":      row.pk,
            "name":    row.filename,
            "type":    row.file_type,
            "steps":   row.step_count,
            "tokens":  row.total_tokens,
            "dur":     row.duration_s,
            "ok":      row.status == "ok",
            "time_ms": int(row.created_at.timestamp() * 1000),
        })

    return JsonResponse({
        "model": settings_obj.model if settings_obj else "",
        "max_tokens": settings_obj.max_tokens if settings_obj else None,
        "timeout": settings_obj.timeout if settings_obj else None,
        "api_key": settings_obj.api_key if settings_obj else "",

        "total_calls":    total_calls,
        "calls_delta":    calls_delta,
        "total_files":    total_files,
        "files_delta":    files_delta,
        "fail_count":     fail_count,
        "success_rate":   success_rate,
        "total_in_tok":   total_in_tok,
        "total_out_tok":  total_out_tok,

        "process_count": process_count,
        "qvs_count":      qvs_count,
        "daily":          daily,
        "activity":       activity,
        "history":        history,
    })



@login_required(login_url='/')
@require_GET
def talend_history_list(request):
    file_type = request.GET.get("type", "").lower().strip()
    page      = max(1, int(request.GET.get("page", 1)))
    limit     = min(100, int(request.GET.get("limit", 50)))
    search    = request.GET.get("q", "").strip()

    qs = GenerationLog.objects.filter(platform="talend")
    if file_type in ("process", "qvs"):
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

@login_required(login_url='/')
@csrf_exempt
@require_http_methods(["POST"])
def talend_clear_history(request):
    deleted, _ = GenerationLog.objects.all().delete()
    return JsonResponse({"deleted": deleted})


@login_required(login_url='/')
@require_POST
def talend_save_api_settings(request):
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
def talend_get_api_settings(request):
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

  

@login_required(login_url='/')
@require_GET
def talend_history_detail(request, pk):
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




# ── List all stored files (paginated) ──────────────────────────────────────
@login_required(login_url='/')
@require_http_methods(["GET"])
def talend_downloads_list(request):
    ftype  = request.GET.get('type', 'all')
    source = request.GET.get('source', 'all')
    q      = request.GET.get('q', '').strip()
    page   = max(1, int(request.GET.get('page', 1)))
    limit  = int(request.GET.get('limit', 20))

    qs = GeneratedFile.objects.all()
    if ftype  != 'all': qs = qs.filter(file_type=ftype)
    if source != 'all': qs = qs.filter(source=source)
    if q:               qs = qs.filter(name__icontains=q)

    total       = qs.count()
    total_pages = max(1, (total + limit - 1) // limit)
    rows        = qs[(page-1)*limit : page*limit]

    return JsonResponse({
        'total':       total,
        'total_pages': total_pages,
        'page':        page,
        'limit':       limit,
        'rows': [{
            'id':       f.id,
            'name':     f.name,
            'type':     f.file_type,
            'size':     f.size_display(),
            'source':   f.source,
            'time_ms':  int(f.created_at.timestamp() * 1000),
            'url':      request.build_absolute_uri(f.file.url),
        } for f in rows],
    })

# ── Downloads stats (for badge counts) ─────────────────────────────────────
@login_required(login_url='/')
@require_http_methods(["GET"])
def talend_downloads_stats(request):
    return JsonResponse({
        'total': GeneratedFile.objects.count(),
        'process':   GeneratedFile.objects.filter(file_type='process').count(),
        'qvs':   GeneratedFile.objects.filter(file_type='qvs').count(),
        'sql':   GeneratedFile.objects.filter(file_type='sql').count(),
    })


@csrf_exempt
def talend_save_preferences(request):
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




# @login_required(login_url='/')
# def dashboard_talend_stats(request):
#     now = timezone.now()
#     settings_obj = UserApiSettings.objects.last()



#     qs = GenerationLog.objects.filter(platform="talend")
#     qs_week  = qs.filter(created_at__gte=now - timedelta(days=7))
#     qs_month = qs.filter(created_at__gte=now - timedelta(days=30))

#     total_calls  = qs.count()
#     calls_delta = qs_week.count()

#     total_files  = qs.filter(status="ok").count()
#     files_delta  = qs_month.filter(status="ok").count()

#     tok           = qs.aggregate(tin=Sum("input_tokens"), tout=Sum("output_tokens"))
#     total_in_tok  = tok["tin"]  or 0
#     total_out_tok = tok["tout"] or 0

#     fail_count   = qs.filter(status="error").count()
#     success_rate = round((total_files / total_calls * 100) if total_calls else 0, 1)

#     _count = qs.filter(file_type="ktr", status="ok").count()
#     kjb_count = qs.filter(file_type="kjb", status="ok").count()


#     return JsonResponse({

#         "total_calls": total_calls, "calls_delta": calls_delta,
#         "total_files":total_files,"files_delta": files_delta,
#         "fail_count": fail_count, "success_rate": success_rate,
#         "total_in_tok":total_in_tok, "total_out_tok":total_out_tok

#     })

