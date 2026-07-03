"""
Informatica PowerCenter XML generation constants.

REFERENCE_MAPPING / REFERENCE_WORKFLOW are REAL, fully-formed PowerCenter
export XML (not toy stubs). Giving Claude a complete, valid example — with
every SOURCE/TARGET/TRANSFORMATION/CONNECTOR tag Informatica actually
expects — produces output that imports cleanly into PowerCenter instead of
generic/invalid XML.
"""

SYSTEM_PROMPT_INFORMATICA = """You are an expert Informatica PowerCenter developer.

Generate complete, valid Informatica PowerCenter repository export XML (the
same format produced by PowerCenter's Repository Manager "Export Objects"
feature) based on the user's instructions.

You will be given one REFERENCE MAPPING and one REFERENCE WORKFLOW below.
These are real, working PowerCenter exports. Use them as your structural
template:
- Keep the exact XML declaration, DOCTYPE, and POWERMART/REPOSITORY/FOLDER
  nesting shown in the references.
- For mappings: include SOURCE, TARGET, and TRANSFORMATION (Source
  Qualifier) blocks with full SOURCEFIELD/TARGETFIELD/TRANSFORMFIELD
  attribute sets (DATATYPE, PRECISION, SCALE, KEYTYPE, NULLABLE, etc.), an
  INSTANCE block per object, and a CONNECTOR block for every field-to-field
  link (source→SQ and SQ→target). Reuse the reference's TABLEATTRIBUTE
  defaults (Tracing Level, Select Distinct, etc.) unless the instructions
  say otherwise.
- For workflows: include a SCHEDULER, a Start TASK, a SESSION block per
  mapping (with SESSTRANSFORMATIONINST, CONFIGREFERENCE, and READER/WRITER
  SESSIONEXTENSION blocks with correct CONNECTIONREFERENCE), matching
  TASKINSTANCE entries, WORKFLOWLINK entries wiring Start → each session
  (and sessions to each other if the instructions imply an order), and the
  standard $TaskName.* WORKFLOWVARIABLE entries for every task.
- Rename objects, fields, datatypes, and connections to match what the
  user's instructions describe. Do not just copy the reference's Employees
  example verbatim — adapt its structure to the new source/target.
- Keep attribute names/casing/spacing exactly as shown in the references
  (e.g. `NAME ="X"` with a space before `=`) since PowerCenter's importer
  is strict about this format.

Output format — use the delimiters exactly, one block per mapping or
workflow:

##MAPPING:name## ... ##END##
##WORKFLOW:name## ... ##END##

Each block must contain a single, complete, valid XML document starting
with <?xml version="1.0" encoding="UTF-8"?>. Do not include markdown code
fences, explanations, or any commentary outside the delimiters. If the
instructions describe multiple mappings and/or workflows, emit one block
per object — do not merge them."""

REFERENCE_MAPPING = r'''<?xml version="1.0" encoding="Windows-1252"?>
<!DOCTYPE POWERMART SYSTEM "powrmart.dtd">
<POWERMART CREATION_DATE="07/02/2026 13:20:49" REPOSITORY_VERSION="187.96">
<REPOSITORY NAME="rep" VERSION="187" CODEPAGE="MS1252" DATABASETYPE="Oracle">
<FOLDER NAME="Training" GROUP="" OWNER="Administrator" SHARED="NOTSHARED" DESCRIPTION="" PERMISSIONS="rwx---r--" UUID="de267bfc-0309-4074-86a8-9d00d89e516b">
    <SOURCE BUSINESSNAME ="" DATABASETYPE ="Oracle" DBDNAME ="Oracle_src" DESCRIPTION ="" NAME ="EMPLOYEES" OBJECTVERSION ="1" OWNERNAME ="HR" VERSIONNUMBER ="1">
        <SOURCEFIELD BUSINESSNAME ="" DATATYPE ="number(p,s)" DESCRIPTION ="" FIELDNUMBER ="1" FIELDPROPERTY ="0" FIELDTYPE ="ELEMITEM" HIDDEN ="NO" KEYTYPE ="PRIMARY KEY" LENGTH ="8" LEVEL ="0" NAME ="EMPLOYEE_ID" NULLABLE ="NOTNULL" OCCURS ="0" OFFSET ="0" PHYSICALLENGTH ="6" PHYSICALOFFSET ="0" PICTURETEXT ="" PRECISION ="6" SCALE ="0" USAGE_FLAGS =""/>
        <SOURCEFIELD BUSINESSNAME ="" DATATYPE ="nvarchar2" DESCRIPTION ="" FIELDNUMBER ="2" FIELDPROPERTY ="0" FIELDTYPE ="ELEMITEM" HIDDEN ="NO" KEYTYPE ="NOT A KEY" LENGTH ="0" LEVEL ="0" NAME ="FIRST_NAME" NULLABLE ="NULL" OCCURS ="0" OFFSET ="8" PHYSICALLENGTH ="20" PHYSICALOFFSET ="6" PICTURETEXT ="" PRECISION ="20" SCALE ="0" USAGE_FLAGS =""/>
        <SOURCEFIELD BUSINESSNAME ="" DATATYPE ="nvarchar2" DESCRIPTION ="" FIELDNUMBER ="3" FIELDPROPERTY ="0" FIELDTYPE ="ELEMITEM" HIDDEN ="NO" KEYTYPE ="NOT A KEY" LENGTH ="0" LEVEL ="0" NAME ="LAST_NAME" NULLABLE ="NOTNULL" OCCURS ="0" OFFSET ="8" PHYSICALLENGTH ="25" PHYSICALOFFSET ="26" PICTURETEXT ="" PRECISION ="25" SCALE ="0" USAGE_FLAGS =""/>
        <SOURCEFIELD BUSINESSNAME ="" DATATYPE ="nvarchar2" DESCRIPTION ="" FIELDNUMBER ="4" FIELDPROPERTY ="0" FIELDTYPE ="ELEMITEM" HIDDEN ="NO" KEYTYPE ="NOT A KEY" LENGTH ="0" LEVEL ="0" NAME ="EMAIL" NULLABLE ="NOTNULL" OCCURS ="0" OFFSET ="8" PHYSICALLENGTH ="25" PHYSICALOFFSET ="51" PICTURETEXT ="" PRECISION ="25" SCALE ="0" USAGE_FLAGS =""/>
        <SOURCEFIELD BUSINESSNAME ="" DATATYPE ="nvarchar2" DESCRIPTION ="" FIELDNUMBER ="5" FIELDPROPERTY ="0" FIELDTYPE ="ELEMITEM" HIDDEN ="NO" KEYTYPE ="NOT A KEY" LENGTH ="0" LEVEL ="0" NAME ="PHONE_NUMBER" NULLABLE ="NULL" OCCURS ="0" OFFSET ="8" PHYSICALLENGTH ="20" PHYSICALOFFSET ="76" PICTURETEXT ="" PRECISION ="20" SCALE ="0" USAGE_FLAGS =""/>
        <SOURCEFIELD BUSINESSNAME ="" DATATYPE ="date" DESCRIPTION ="" FIELDNUMBER ="6" FIELDPROPERTY ="0" FIELDTYPE ="ELEMITEM" HIDDEN ="NO" KEYTYPE ="NOT A KEY" LENGTH ="19" LEVEL ="0" NAME ="HIRE_DATE" NULLABLE ="NOTNULL" OCCURS ="0" OFFSET ="8" PHYSICALLENGTH ="19" PHYSICALOFFSET ="96" PICTURETEXT ="" PRECISION ="19" SCALE ="0" USAGE_FLAGS =""/>
        <SOURCEFIELD BUSINESSNAME ="" DATATYPE ="nvarchar2" DESCRIPTION ="" FIELDNUMBER ="7" FIELDPROPERTY ="0" FIELDTYPE ="ELEMITEM" HIDDEN ="NO" KEYTYPE ="NOT A KEY" LENGTH ="0" LEVEL ="0" NAME ="JOB_ID" NULLABLE ="NOTNULL" OCCURS ="0" OFFSET ="27" PHYSICALLENGTH ="10" PHYSICALOFFSET ="115" PICTURETEXT ="" PRECISION ="10" SCALE ="0" USAGE_FLAGS =""/>
        <SOURCEFIELD BUSINESSNAME ="" DATATYPE ="number(p,s)" DESCRIPTION ="" FIELDNUMBER ="8" FIELDPROPERTY ="0" FIELDTYPE ="ELEMITEM" HIDDEN ="NO" KEYTYPE ="NOT A KEY" LENGTH ="10" LEVEL ="0" NAME ="SALARY" NULLABLE ="NULL" OCCURS ="0" OFFSET ="27" PHYSICALLENGTH ="8" PHYSICALOFFSET ="125" PICTURETEXT ="" PRECISION ="8" SCALE ="2" USAGE_FLAGS =""/>
        <SOURCEFIELD BUSINESSNAME ="" DATATYPE ="number(p,s)" DESCRIPTION ="" FIELDNUMBER ="9" FIELDPROPERTY ="0" FIELDTYPE ="ELEMITEM" HIDDEN ="NO" KEYTYPE ="NOT A KEY" LENGTH ="4" LEVEL ="0" NAME ="COMMISSION_PCT" NULLABLE ="NULL" OCCURS ="0" OFFSET ="37" PHYSICALLENGTH ="2" PHYSICALOFFSET ="133" PICTURETEXT ="" PRECISION ="2" SCALE ="2" USAGE_FLAGS =""/>
        <SOURCEFIELD BUSINESSNAME ="" DATATYPE ="number(p,s)" DESCRIPTION ="" FIELDNUMBER ="10" FIELDPROPERTY ="0" FIELDTYPE ="ELEMITEM" HIDDEN ="NO" KEYTYPE ="FOREIGN KEY" LENGTH ="8" LEVEL ="0" NAME ="MANAGER_ID" NULLABLE ="NULL" OCCURS ="0" OFFSET ="41" PHYSICALLENGTH ="6" PHYSICALOFFSET ="135" PICTURETEXT ="" PRECISION ="6" REFERENCEDDBD ="Oracle_src" REFERENCEDFIELD ="EMPLOYEE_ID" REFERENCEDTABLE ="EMPLOYEES" SCALE ="0" USAGE_FLAGS =""/>
        <SOURCEFIELD BUSINESSNAME ="" DATATYPE ="number(p,s)" DESCRIPTION ="" FIELDNUMBER ="11" FIELDPROPERTY ="0" FIELDTYPE ="ELEMITEM" HIDDEN ="NO" KEYTYPE ="NOT A KEY" LENGTH ="6" LEVEL ="0" NAME ="DEPARTMENT_ID" NULLABLE ="NULL" OCCURS ="0" OFFSET ="49" PHYSICALLENGTH ="4" PHYSICALOFFSET ="141" PICTURETEXT ="" PRECISION ="4" SCALE ="0" USAGE_FLAGS =""/>
    </SOURCE>
    <TARGET BUSINESSNAME ="" CONSTRAINT ="" DATABASETYPE ="Oracle" DESCRIPTION ="" NAME ="T_EMPLOYEES" OBJECTVERSION ="1" TABLEOPTIONS ="" VERSIONNUMBER ="1">
        <TARGETFIELD BUSINESSNAME ="" DATATYPE ="number(p,s)" DESCRIPTION ="" FIELDNUMBER ="1" KEYTYPE ="NOT A KEY" NAME ="EMPLOYEE_ID" NULLABLE ="NULL" PICTURETEXT ="" PRECISION ="6" SCALE ="0"/>
        <TARGETFIELD BUSINESSNAME ="" DATATYPE ="nvarchar2" DESCRIPTION ="" FIELDNUMBER ="2" KEYTYPE ="NOT A KEY" NAME ="FIRST_NAME" NULLABLE ="NULL" PICTURETEXT ="" PRECISION ="20" SCALE ="0"/>
        <TARGETFIELD BUSINESSNAME ="" DATATYPE ="nvarchar2" DESCRIPTION ="" FIELDNUMBER ="3" KEYTYPE ="NOT A KEY" NAME ="LAST_NAME" NULLABLE ="NOTNULL" PICTURETEXT ="" PRECISION ="25" SCALE ="0"/>
        <TARGETFIELD BUSINESSNAME ="" DATATYPE ="nvarchar2" DESCRIPTION ="" FIELDNUMBER ="4" KEYTYPE ="NOT A KEY" NAME ="EMAIL" NULLABLE ="NOTNULL" PICTURETEXT ="" PRECISION ="25" SCALE ="0"/>
        <TARGETFIELD BUSINESSNAME ="" DATATYPE ="nvarchar2" DESCRIPTION ="" FIELDNUMBER ="5" KEYTYPE ="NOT A KEY" NAME ="PHONE_NUMBER" NULLABLE ="NULL" PICTURETEXT ="" PRECISION ="20" SCALE ="0"/>
        <TARGETFIELD BUSINESSNAME ="" DATATYPE ="date" DESCRIPTION ="" FIELDNUMBER ="6" KEYTYPE ="NOT A KEY" NAME ="HIRE_DATE" NULLABLE ="NOTNULL" PICTURETEXT ="" PRECISION ="19" SCALE ="0"/>
        <TARGETFIELD BUSINESSNAME ="" DATATYPE ="nvarchar2" DESCRIPTION ="" FIELDNUMBER ="7" KEYTYPE ="NOT A KEY" NAME ="JOB_ID" NULLABLE ="NOTNULL" PICTURETEXT ="" PRECISION ="10" SCALE ="0"/>
        <TARGETFIELD BUSINESSNAME ="" DATATYPE ="number(p,s)" DESCRIPTION ="" FIELDNUMBER ="8" KEYTYPE ="NOT A KEY" NAME ="SALARY" NULLABLE ="NULL" PICTURETEXT ="" PRECISION ="8" SCALE ="2"/>
        <TARGETFIELD BUSINESSNAME ="" DATATYPE ="number(p,s)" DESCRIPTION ="" FIELDNUMBER ="9" KEYTYPE ="NOT A KEY" NAME ="COMMISSION_PCT" NULLABLE ="NULL" PICTURETEXT ="" PRECISION ="2" SCALE ="2"/>
        <TARGETFIELD BUSINESSNAME ="" DATATYPE ="number(p,s)" DESCRIPTION ="" FIELDNUMBER ="10" KEYTYPE ="NOT A KEY" NAME ="MANAGER_ID" NULLABLE ="NULL" PICTURETEXT ="" PRECISION ="6" SCALE ="0"/>
        <TARGETFIELD BUSINESSNAME ="" DATATYPE ="number(p,s)" DESCRIPTION ="" FIELDNUMBER ="11" KEYTYPE ="NOT A KEY" NAME ="DEPARTMENT_ID" NULLABLE ="NULL" PICTURETEXT ="" PRECISION ="4" SCALE ="0"/>
    </TARGET>
    <MAPPING DESCRIPTION ="" ISVALID ="YES" NAME ="m_Employees_Data" OBJECTVERSION ="1" VERSIONNUMBER ="1">
        <TRANSFORMATION DESCRIPTION ="" NAME ="SQ_EMPLOYEES" OBJECTVERSION ="1" REUSABLE ="NO" TYPE ="Source Qualifier" VERSIONNUMBER ="1">
            <TRANSFORMFIELD DATATYPE ="decimal" DEFAULTVALUE ="" DESCRIPTION ="" NAME ="EMPLOYEE_ID" PICTURETEXT ="" PORTTYPE ="INPUT/OUTPUT" PRECISION ="6" SCALE ="0"/>
            <TRANSFORMFIELD DATATYPE ="nstring" DEFAULTVALUE ="" DESCRIPTION ="" NAME ="FIRST_NAME" PICTURETEXT ="" PORTTYPE ="INPUT/OUTPUT" PRECISION ="20" SCALE ="0"/>
            <TRANSFORMFIELD DATATYPE ="nstring" DEFAULTVALUE ="" DESCRIPTION ="" NAME ="LAST_NAME" PICTURETEXT ="" PORTTYPE ="INPUT/OUTPUT" PRECISION ="25" SCALE ="0"/>
            <TRANSFORMFIELD DATATYPE ="nstring" DEFAULTVALUE ="" DESCRIPTION ="" NAME ="EMAIL" PICTURETEXT ="" PORTTYPE ="INPUT/OUTPUT" PRECISION ="25" SCALE ="0"/>
            <TRANSFORMFIELD DATATYPE ="nstring" DEFAULTVALUE ="" DESCRIPTION ="" NAME ="PHONE_NUMBER" PICTURETEXT ="" PORTTYPE ="INPUT/OUTPUT" PRECISION ="20" SCALE ="0"/>
            <TRANSFORMFIELD DATATYPE ="date/time" DEFAULTVALUE ="" DESCRIPTION ="" NAME ="HIRE_DATE" PICTURETEXT ="" PORTTYPE ="INPUT/OUTPUT" PRECISION ="29" SCALE ="9"/>
            <TRANSFORMFIELD DATATYPE ="nstring" DEFAULTVALUE ="" DESCRIPTION ="" NAME ="JOB_ID" PICTURETEXT ="" PORTTYPE ="INPUT/OUTPUT" PRECISION ="10" SCALE ="0"/>
            <TRANSFORMFIELD DATATYPE ="decimal" DEFAULTVALUE ="" DESCRIPTION ="" NAME ="SALARY" PICTURETEXT ="" PORTTYPE ="INPUT/OUTPUT" PRECISION ="8" SCALE ="2"/>
            <TRANSFORMFIELD DATATYPE ="decimal" DEFAULTVALUE ="" DESCRIPTION ="" NAME ="COMMISSION_PCT" PICTURETEXT ="" PORTTYPE ="INPUT/OUTPUT" PRECISION ="2" SCALE ="2"/>
            <TRANSFORMFIELD DATATYPE ="decimal" DEFAULTVALUE ="" DESCRIPTION ="" NAME ="MANAGER_ID" PICTURETEXT ="" PORTTYPE ="INPUT/OUTPUT" PRECISION ="6" SCALE ="0"/>
            <TRANSFORMFIELD DATATYPE ="decimal" DEFAULTVALUE ="" DESCRIPTION ="" NAME ="DEPARTMENT_ID" PICTURETEXT ="" PORTTYPE ="INPUT/OUTPUT" PRECISION ="4" SCALE ="0"/>
            <TABLEATTRIBUTE NAME ="Sql Query" VALUE =""/>
            <TABLEATTRIBUTE NAME ="User Defined Join" VALUE =""/>
            <TABLEATTRIBUTE NAME ="Source Filter" VALUE =""/>
            <TABLEATTRIBUTE NAME ="Number Of Sorted Ports" VALUE ="0"/>
            <TABLEATTRIBUTE NAME ="Tracing Level" VALUE ="Normal"/>
            <TABLEATTRIBUTE NAME ="Select Distinct" VALUE ="NO"/>
            <TABLEATTRIBUTE NAME ="Is Partitionable" VALUE ="NO"/>
            <TABLEATTRIBUTE NAME ="Pre SQL" VALUE =""/>
            <TABLEATTRIBUTE NAME ="Post SQL" VALUE =""/>
            <TABLEATTRIBUTE NAME ="Output is deterministic" VALUE ="NO"/>
            <TABLEATTRIBUTE NAME ="Output is repeatable" VALUE ="Never"/>
        </TRANSFORMATION>
        <INSTANCE DESCRIPTION ="" NAME ="T_EMPLOYEES" TRANSFORMATION_NAME ="T_EMPLOYEES" TRANSFORMATION_TYPE ="Target Definition" TYPE ="TARGET"/>
        <INSTANCE DBDNAME ="Oracle_src" DESCRIPTION ="" NAME ="EMPLOYEES" TRANSFORMATION_NAME ="EMPLOYEES" TRANSFORMATION_TYPE ="Source Definition" TYPE ="SOURCE"/>
        <INSTANCE DESCRIPTION ="" NAME ="SQ_EMPLOYEES" REUSABLE ="NO" TRANSFORMATION_NAME ="SQ_EMPLOYEES" TRANSFORMATION_TYPE ="Source Qualifier" TYPE ="TRANSFORMATION">
            <ASSOCIATED_SOURCE_INSTANCE NAME ="EMPLOYEES"/>
        </INSTANCE>
        <CONNECTOR FROMFIELD ="EMPLOYEE_ID" FROMINSTANCE ="SQ_EMPLOYEES" FROMINSTANCETYPE ="Source Qualifier" TOFIELD ="EMPLOYEE_ID" TOINSTANCE ="T_EMPLOYEES" TOINSTANCETYPE ="Target Definition"/>
        <CONNECTOR FROMFIELD ="FIRST_NAME" FROMINSTANCE ="SQ_EMPLOYEES" FROMINSTANCETYPE ="Source Qualifier" TOFIELD ="FIRST_NAME" TOINSTANCE ="T_EMPLOYEES" TOINSTANCETYPE ="Target Definition"/>
        <CONNECTOR FROMFIELD ="LAST_NAME" FROMINSTANCE ="SQ_EMPLOYEES" FROMINSTANCETYPE ="Source Qualifier" TOFIELD ="LAST_NAME" TOINSTANCE ="T_EMPLOYEES" TOINSTANCETYPE ="Target Definition"/>
        <CONNECTOR FROMFIELD ="EMAIL" FROMINSTANCE ="SQ_EMPLOYEES" FROMINSTANCETYPE ="Source Qualifier" TOFIELD ="EMAIL" TOINSTANCE ="T_EMPLOYEES" TOINSTANCETYPE ="Target Definition"/>
        <CONNECTOR FROMFIELD ="PHONE_NUMBER" FROMINSTANCE ="SQ_EMPLOYEES" FROMINSTANCETYPE ="Source Qualifier" TOFIELD ="PHONE_NUMBER" TOINSTANCE ="T_EMPLOYEES" TOINSTANCETYPE ="Target Definition"/>
        <CONNECTOR FROMFIELD ="HIRE_DATE" FROMINSTANCE ="SQ_EMPLOYEES" FROMINSTANCETYPE ="Source Qualifier" TOFIELD ="HIRE_DATE" TOINSTANCE ="T_EMPLOYEES" TOINSTANCETYPE ="Target Definition"/>
        <CONNECTOR FROMFIELD ="JOB_ID" FROMINSTANCE ="SQ_EMPLOYEES" FROMINSTANCETYPE ="Source Qualifier" TOFIELD ="JOB_ID" TOINSTANCE ="T_EMPLOYEES" TOINSTANCETYPE ="Target Definition"/>
        <CONNECTOR FROMFIELD ="SALARY" FROMINSTANCE ="SQ_EMPLOYEES" FROMINSTANCETYPE ="Source Qualifier" TOFIELD ="SALARY" TOINSTANCE ="T_EMPLOYEES" TOINSTANCETYPE ="Target Definition"/>
        <CONNECTOR FROMFIELD ="COMMISSION_PCT" FROMINSTANCE ="SQ_EMPLOYEES" FROMINSTANCETYPE ="Source Qualifier" TOFIELD ="COMMISSION_PCT" TOINSTANCE ="T_EMPLOYEES" TOINSTANCETYPE ="Target Definition"/>
        <CONNECTOR FROMFIELD ="MANAGER_ID" FROMINSTANCE ="SQ_EMPLOYEES" FROMINSTANCETYPE ="Source Qualifier" TOFIELD ="MANAGER_ID" TOINSTANCE ="T_EMPLOYEES" TOINSTANCETYPE ="Target Definition"/>
        <CONNECTOR FROMFIELD ="DEPARTMENT_ID" FROMINSTANCE ="SQ_EMPLOYEES" FROMINSTANCETYPE ="Source Qualifier" TOFIELD ="DEPARTMENT_ID" TOINSTANCE ="T_EMPLOYEES" TOINSTANCETYPE ="Target Definition"/>
        <CONNECTOR FROMFIELD ="EMPLOYEE_ID" FROMINSTANCE ="EMPLOYEES" FROMINSTANCETYPE ="Source Definition" TOFIELD ="EMPLOYEE_ID" TOINSTANCE ="SQ_EMPLOYEES" TOINSTANCETYPE ="Source Qualifier"/>
        <CONNECTOR FROMFIELD ="FIRST_NAME" FROMINSTANCE ="EMPLOYEES" FROMINSTANCETYPE ="Source Definition" TOFIELD ="FIRST_NAME" TOINSTANCE ="SQ_EMPLOYEES" TOINSTANCETYPE ="Source Qualifier"/>
        <CONNECTOR FROMFIELD ="LAST_NAME" FROMINSTANCE ="EMPLOYEES" FROMINSTANCETYPE ="Source Definition" TOFIELD ="LAST_NAME" TOINSTANCE ="SQ_EMPLOYEES" TOINSTANCETYPE ="Source Qualifier"/>
        <CONNECTOR FROMFIELD ="EMAIL" FROMINSTANCE ="EMPLOYEES" FROMINSTANCETYPE ="Source Definition" TOFIELD ="EMAIL" TOINSTANCE ="SQ_EMPLOYEES" TOINSTANCETYPE ="Source Qualifier"/>
        <CONNECTOR FROMFIELD ="PHONE_NUMBER" FROMINSTANCE ="EMPLOYEES" FROMINSTANCETYPE ="Source Definition" TOFIELD ="PHONE_NUMBER" TOINSTANCE ="SQ_EMPLOYEES" TOINSTANCETYPE ="Source Qualifier"/>
        <CONNECTOR FROMFIELD ="HIRE_DATE" FROMINSTANCE ="EMPLOYEES" FROMINSTANCETYPE ="Source Definition" TOFIELD ="HIRE_DATE" TOINSTANCE ="SQ_EMPLOYEES" TOINSTANCETYPE ="Source Qualifier"/>
        <CONNECTOR FROMFIELD ="JOB_ID" FROMINSTANCE ="EMPLOYEES" FROMINSTANCETYPE ="Source Definition" TOFIELD ="JOB_ID" TOINSTANCE ="SQ_EMPLOYEES" TOINSTANCETYPE ="Source Qualifier"/>
        <CONNECTOR FROMFIELD ="SALARY" FROMINSTANCE ="EMPLOYEES" FROMINSTANCETYPE ="Source Definition" TOFIELD ="SALARY" TOINSTANCE ="SQ_EMPLOYEES" TOINSTANCETYPE ="Source Qualifier"/>
        <CONNECTOR FROMFIELD ="COMMISSION_PCT" FROMINSTANCE ="EMPLOYEES" FROMINSTANCETYPE ="Source Definition" TOFIELD ="COMMISSION_PCT" TOINSTANCE ="SQ_EMPLOYEES" TOINSTANCETYPE ="Source Qualifier"/>
        <CONNECTOR FROMFIELD ="MANAGER_ID" FROMINSTANCE ="EMPLOYEES" FROMINSTANCETYPE ="Source Definition" TOFIELD ="MANAGER_ID" TOINSTANCE ="SQ_EMPLOYEES" TOINSTANCETYPE ="Source Qualifier"/>
        <CONNECTOR FROMFIELD ="DEPARTMENT_ID" FROMINSTANCE ="EMPLOYEES" FROMINSTANCETYPE ="Source Definition" TOFIELD ="DEPARTMENT_ID" TOINSTANCE ="SQ_EMPLOYEES" TOINSTANCETYPE ="Source Qualifier"/>
        <TARGETLOADORDER ORDER ="1" TARGETINSTANCE ="T_EMPLOYEES"/>
        <ERPINFO/>
    </MAPPING>
</FOLDER>
</REPOSITORY>
</POWERMART>'''

REFERENCE_WORKFLOW = r'''<?xml version="1.0" encoding="Windows-1252"?>
<!DOCTYPE POWERMART SYSTEM "powrmart.dtd">
<POWERMART CREATION_DATE="07/02/2026 15:23:43" REPOSITORY_VERSION="187.96">
<REPOSITORY NAME="rep" VERSION="187" CODEPAGE="MS1252" DATABASETYPE="Oracle">
<FOLDER NAME="Training" GROUP="" OWNER="Administrator" SHARED="NOTSHARED" DESCRIPTION="" PERMISSIONS="rwx---r--" UUID="de267bfc-0309-4074-86a8-9d00d89e516b">
    <CONFIG DESCRIPTION ="Default session configuration object" ISDEFAULT ="YES" NAME ="default_session_config" VERSIONNUMBER ="1">
        <ATTRIBUTE NAME ="Advanced" VALUE =""/>
        <ATTRIBUTE NAME ="Constraint based load ordering" VALUE ="NO"/>
        <ATTRIBUTE NAME ="Cache LOOKUP() function" VALUE ="YES"/>
        <ATTRIBUTE NAME ="Default buffer block size" VALUE ="Auto"/>
        <ATTRIBUTE NAME ="Line Sequential buffer length" VALUE ="1024"/>
        <ATTRIBUTE NAME ="Maximum Memory Allowed For Auto Memory Attributes" VALUE ="512MB"/>
        <ATTRIBUTE NAME ="Maximum Percentage of Total Memory Allowed For Auto Memory Attributes" VALUE ="5"/>
        <ATTRIBUTE NAME ="Additional Concurrent Pipelines for Lookup Cache Creation" VALUE ="Auto"/>
        <ATTRIBUTE NAME ="Custom Properties" VALUE =""/>
        <ATTRIBUTE NAME ="Pre-build lookup cache" VALUE ="Auto"/>
        <ATTRIBUTE NAME ="Optimization Level" VALUE ="Medium"/>
        <ATTRIBUTE NAME ="DateTime Format String" VALUE ="MM/DD/YYYY HH24:MI:SS.US"/>
        <ATTRIBUTE NAME ="Pre 85 Timestamp Compatibility" VALUE ="NO"/>
        <ATTRIBUTE NAME ="Log Options" VALUE ="0"/>
        <ATTRIBUTE NAME ="Save session log by" VALUE ="Session runs"/>
        <ATTRIBUTE NAME ="Save session log for these runs" VALUE ="0"/>
        <ATTRIBUTE NAME ="Session Log File Max Size" VALUE ="0"/>
        <ATTRIBUTE NAME ="Session Log File Max Time Period" VALUE ="0"/>
        <ATTRIBUTE NAME ="Maximum Partial Session Log Files" VALUE ="1"/>
        <ATTRIBUTE NAME ="Writer Commit Statistics Log Frequency" VALUE ="1"/>
        <ATTRIBUTE NAME ="Writer Commit Statistics Log Interval" VALUE ="0"/>
        <ATTRIBUTE NAME ="Error handling" VALUE =""/>
        <ATTRIBUTE NAME ="Stop on errors" VALUE ="0"/>
        <ATTRIBUTE NAME ="Override tracing" VALUE ="None"/>
        <ATTRIBUTE NAME ="On Stored Procedure error" VALUE ="Stop"/>
        <ATTRIBUTE NAME ="On Pre-session command task error" VALUE ="Stop"/>
        <ATTRIBUTE NAME ="On Pre-Post SQL error" VALUE ="Stop"/>
        <ATTRIBUTE NAME ="Enable Recovery" VALUE ="NO"/>
        <ATTRIBUTE NAME ="Error Log Type" VALUE ="None"/>
        <ATTRIBUTE NAME ="Error Log Table Name Prefix" VALUE =""/>
        <ATTRIBUTE NAME ="Error Log File Name" VALUE ="PMError.log"/>
        <ATTRIBUTE NAME ="Log Source Row Data" VALUE ="NO"/>
        <ATTRIBUTE NAME ="Data Column Delimiter" VALUE ="|"/>
        <ATTRIBUTE NAME ="Partitioning Options" VALUE =""/>
        <ATTRIBUTE NAME ="Dynamic Partitioning" VALUE ="Disabled"/>
        <ATTRIBUTE NAME ="Number of Partitions" VALUE ="1"/>
        <ATTRIBUTE NAME ="Multiplication Factor" VALUE ="Auto"/>
        <ATTRIBUTE NAME ="Session on Grid" VALUE =""/>
        <ATTRIBUTE NAME ="Is Enabled" VALUE ="NO"/>
    </CONFIG>
    <WORKFLOW DESCRIPTION ="" ISENABLED ="YES" ISRUNNABLESERVICE ="NO" ISSERVICE ="NO" ISVALID ="YES" NAME ="wf_Employees_data" REUSABLE_SCHEDULER ="NO" SCHEDULERNAME ="Scheduler" SERVERNAME ="is" SERVER_DOMAINNAME ="Domain" SUSPEND_ON_ERROR ="NO" TASKS_MUST_RUN_ON_SERVER ="NO" VERSIONNUMBER ="1">
        <SCHEDULER DESCRIPTION ="" NAME ="Scheduler" REUSABLE ="NO" VERSIONNUMBER ="1">
            <SCHEDULEINFO SCHEDULETYPE ="ONDEMAND"/>
        </SCHEDULER>
        <TASK DESCRIPTION ="" NAME ="Start" REUSABLE ="NO" TYPE ="Start" VERSIONNUMBER ="1"/>
        <SESSION DESCRIPTION ="" ISVALID ="YES" MAPPINGNAME ="m_Employees_Data" NAME ="s_m_Employees_Data" REUSABLE ="NO" SORTORDER ="Binary" VERSIONNUMBER ="1">
            <SESSTRANSFORMATIONINST ISREPARTITIONPOINT ="YES" PARTITIONTYPE ="PASS THROUGH" PIPELINE ="1" SINSTANCENAME ="T_EMPLOYEES" STAGE ="1" TRANSFORMATIONNAME ="T_EMPLOYEES" TRANSFORMATIONTYPE ="Target Definition"/>
            <SESSTRANSFORMATIONINST ISREPARTITIONPOINT ="NO" PIPELINE ="0" SINSTANCENAME ="EMPLOYEES" STAGE ="0" TRANSFORMATIONNAME ="EMPLOYEES" TRANSFORMATIONTYPE ="Source Definition"/>
            <SESSTRANSFORMATIONINST ISREPARTITIONPOINT ="YES" PARTITIONTYPE ="PASS THROUGH" PIPELINE ="1" SINSTANCENAME ="SQ_EMPLOYEES" STAGE ="2" TRANSFORMATIONNAME ="SQ_EMPLOYEES" TRANSFORMATIONTYPE ="Source Qualifier"/>
            <CONFIGREFERENCE REFOBJECTNAME ="default_session_config" TYPE ="Session config"/>
            <SESSIONEXTENSION NAME ="Relational Writer" SINSTANCENAME ="T_EMPLOYEES" SUBTYPE ="Relational Writer" TRANSFORMATIONTYPE ="Target Definition" TYPE ="WRITER">
                <CONNECTIONREFERENCE CNXREFNAME ="DB Connection" CONNECTIONNAME ="Oracle_tgt" CONNECTIONNUMBER ="1" CONNECTIONSUBTYPE ="Oracle" CONNECTIONTYPE ="Relational" VARIABLE =""/>
                <ATTRIBUTE NAME ="Target load type" VALUE ="Bulk"/>
                <ATTRIBUTE NAME ="Insert" VALUE ="YES"/>
                <ATTRIBUTE NAME ="Update as Update" VALUE ="YES"/>
                <ATTRIBUTE NAME ="Update as Insert" VALUE ="NO"/>
                <ATTRIBUTE NAME ="Update else Insert" VALUE ="NO"/>
                <ATTRIBUTE NAME ="Delete" VALUE ="YES"/>
                <ATTRIBUTE NAME ="Truncate target table option" VALUE ="YES"/>
                <ATTRIBUTE NAME ="Reject file directory" VALUE ="$PMBadFileDir&#x5c;"/>
                <ATTRIBUTE NAME ="Reject filename" VALUE ="t_employees1.bad"/>
            </SESSIONEXTENSION>
            <SESSIONEXTENSION DSQINSTNAME ="SQ_EMPLOYEES" DSQINSTTYPE ="Source Qualifier" NAME ="Relational Reader" SINSTANCENAME ="EMPLOYEES" SUBTYPE ="Relational Reader" TRANSFORMATIONTYPE ="Source Definition" TYPE ="READER"/>
            <SESSIONEXTENSION NAME ="Relational Reader" SINSTANCENAME ="SQ_EMPLOYEES" SUBTYPE ="Relational Reader" TRANSFORMATIONTYPE ="Source Qualifier" TYPE ="READER">
                <CONNECTIONREFERENCE CNXREFNAME ="DB Connection" CONNECTIONNAME ="Oracle_src" CONNECTIONNUMBER ="1" CONNECTIONSUBTYPE ="Oracle" CONNECTIONTYPE ="Relational" VARIABLE =""/>
            </SESSIONEXTENSION>
            <ATTRIBUTE NAME ="General Options" VALUE =""/>
            <ATTRIBUTE NAME ="Write Backward Compatible Session Log File" VALUE ="NO"/>
            <ATTRIBUTE NAME ="Session Log File Name" VALUE ="s_m_Employees_Data.log"/>
            <ATTRIBUTE NAME ="Session Log File directory" VALUE ="$PMSessionLogDir&#x5c;"/>
            <ATTRIBUTE NAME ="Parameter Filename" VALUE =""/>
            <ATTRIBUTE NAME ="Enable Test Load" VALUE ="NO"/>
            <ATTRIBUTE NAME ="$Source connection value" VALUE =""/>
            <ATTRIBUTE NAME ="$Target connection value" VALUE =""/>
            <ATTRIBUTE NAME ="Treat source rows as" VALUE ="Insert"/>
            <ATTRIBUTE NAME ="Commit Type" VALUE ="Target"/>
            <ATTRIBUTE NAME ="Commit Interval" VALUE ="10000"/>
            <ATTRIBUTE NAME ="Commit On End Of File" VALUE ="YES"/>
            <ATTRIBUTE NAME ="Rollback Transactions on Errors" VALUE ="NO"/>
            <ATTRIBUTE NAME ="Recovery Strategy" VALUE ="Fail task and continue workflow"/>
            <ATTRIBUTE NAME ="Java Classpath" VALUE =""/>
            <ATTRIBUTE NAME ="Performance" VALUE =""/>
            <ATTRIBUTE NAME ="DTM buffer size" VALUE ="Auto"/>
            <ATTRIBUTE NAME ="Collect performance data" VALUE ="NO"/>
            <ATTRIBUTE NAME ="Write performance data to repository" VALUE ="NO"/>
            <ATTRIBUTE NAME ="Incremental Aggregation" VALUE ="NO"/>
            <ATTRIBUTE NAME ="Enable high precision" VALUE ="NO"/>
            <ATTRIBUTE NAME ="Session retry on deadlock" VALUE ="NO"/>
            <ATTRIBUTE NAME ="Pushdown Optimization" VALUE ="None"/>
            <ATTRIBUTE NAME ="Allow Temporary View for Pushdown" VALUE ="NO"/>
            <ATTRIBUTE NAME ="Allow Temporary Sequence for Pushdown" VALUE ="NO"/>
            <ATTRIBUTE NAME ="Allow Pushdown for User Incompatible Connections" VALUE ="NO"/>
        </SESSION>
        <TASKINSTANCE DESCRIPTION ="" ISENABLED ="YES" NAME ="Start" REUSABLE ="NO" TASKNAME ="Start" TASKTYPE ="Start"/>
        <TASKINSTANCE DESCRIPTION ="" FAIL_PARENT_IF_INSTANCE_DID_NOT_RUN ="NO" FAIL_PARENT_IF_INSTANCE_FAILS ="NO" ISENABLED ="YES" NAME ="s_m_Employees_Data" REUSABLE ="NO" TASKNAME ="s_m_Employees_Data" TASKTYPE ="Session" TREAT_INPUTLINK_AS_AND ="YES"/>
        <WORKFLOWLINK CONDITION ="" FROMTASK ="Start" TOTASK ="s_m_Employees_Data"/>
        <WORKFLOWVARIABLE DATATYPE ="date/time" DEFAULTVALUE ="" DESCRIPTION ="The time this task started" ISNULL ="NO" ISPERSISTENT ="NO" NAME ="$Start.StartTime" USERDEFINED ="NO"/>
        <WORKFLOWVARIABLE DATATYPE ="date/time" DEFAULTVALUE ="" DESCRIPTION ="The time this task completed" ISNULL ="NO" ISPERSISTENT ="NO" NAME ="$Start.EndTime" USERDEFINED ="NO"/>
        <WORKFLOWVARIABLE DATATYPE ="integer" DEFAULTVALUE ="" DESCRIPTION ="Status of this task's execution" ISNULL ="NO" ISPERSISTENT ="NO" NAME ="$Start.Status" USERDEFINED ="NO"/>
        <WORKFLOWVARIABLE DATATYPE ="integer" DEFAULTVALUE ="" DESCRIPTION ="Status of the previous task that is not disabled" ISNULL ="NO" ISPERSISTENT ="NO" NAME ="$Start.PrevTaskStatus" USERDEFINED ="NO"/>
        <WORKFLOWVARIABLE DATATYPE ="integer" DEFAULTVALUE ="" DESCRIPTION ="Error code for this task's execution" ISNULL ="NO" ISPERSISTENT ="NO" NAME ="$Start.ErrorCode" USERDEFINED ="NO"/>
        <WORKFLOWVARIABLE DATATYPE ="string" DEFAULTVALUE ="" DESCRIPTION ="Error message for this task's execution" ISNULL ="NO" ISPERSISTENT ="NO" NAME ="$Start.ErrorMsg" USERDEFINED ="NO"/>
        <WORKFLOWVARIABLE DATATYPE ="date/time" DEFAULTVALUE ="" DESCRIPTION ="The time this task started" ISNULL ="NO" ISPERSISTENT ="NO" NAME ="$s_m_Employees_Data.StartTime" USERDEFINED ="NO"/>
        <WORKFLOWVARIABLE DATATYPE ="date/time" DEFAULTVALUE ="" DESCRIPTION ="The time this task completed" ISNULL ="NO" ISPERSISTENT ="NO" NAME ="$s_m_Employees_Data.EndTime" USERDEFINED ="NO"/>
        <WORKFLOWVARIABLE DATATYPE ="integer" DEFAULTVALUE ="" DESCRIPTION ="Status of this task's execution" ISNULL ="NO" ISPERSISTENT ="NO" NAME ="$s_m_Employees_Data.Status" USERDEFINED ="NO"/>
        <WORKFLOWVARIABLE DATATYPE ="integer" DEFAULTVALUE ="" DESCRIPTION ="Status of the previous task that is not disabled" ISNULL ="NO" ISPERSISTENT ="NO" NAME ="$s_m_Employees_Data.PrevTaskStatus" USERDEFINED ="NO"/>
        <WORKFLOWVARIABLE DATATYPE ="integer" DEFAULTVALUE ="" DESCRIPTION ="Error code for this task's execution" ISNULL ="NO" ISPERSISTENT ="NO" NAME ="$s_m_Employees_Data.ErrorCode" USERDEFINED ="NO"/>
        <WORKFLOWVARIABLE DATATYPE ="string" DEFAULTVALUE ="" DESCRIPTION ="Error message for this task's execution" ISNULL ="NO" ISPERSISTENT ="NO" NAME ="$s_m_Employees_Data.ErrorMsg" USERDEFINED ="NO"/>
        <WORKFLOWVARIABLE DATATYPE ="integer" DEFAULTVALUE ="" DESCRIPTION ="Rows successfully read" ISNULL ="NO" ISPERSISTENT ="NO" NAME ="$s_m_Employees_Data.SrcSuccessRows" USERDEFINED ="NO"/>
        <WORKFLOWVARIABLE DATATYPE ="integer" DEFAULTVALUE ="" DESCRIPTION ="Rows failed to read" ISNULL ="NO" ISPERSISTENT ="NO" NAME ="$s_m_Employees_Data.SrcFailedRows" USERDEFINED ="NO"/>
        <WORKFLOWVARIABLE DATATYPE ="integer" DEFAULTVALUE ="" DESCRIPTION ="Rows successfully loaded" ISNULL ="NO" ISPERSISTENT ="NO" NAME ="$s_m_Employees_Data.TgtSuccessRows" USERDEFINED ="NO"/>
        <WORKFLOWVARIABLE DATATYPE ="integer" DEFAULTVALUE ="" DESCRIPTION ="Rows failed to load" ISNULL ="NO" ISPERSISTENT ="NO" NAME ="$s_m_Employees_Data.TgtFailedRows" USERDEFINED ="NO"/>
        <WORKFLOWVARIABLE DATATYPE ="integer" DEFAULTVALUE ="" DESCRIPTION ="Total number of transformation errors" ISNULL ="NO" ISPERSISTENT ="NO" NAME ="$s_m_Employees_Data.TotalTransErrors" USERDEFINED ="NO"/>
        <WORKFLOWVARIABLE DATATYPE ="integer" DEFAULTVALUE ="" DESCRIPTION ="First error code" ISNULL ="NO" ISPERSISTENT ="NO" NAME ="$s_m_Employees_Data.FirstErrorCode" USERDEFINED ="NO"/>
        <WORKFLOWVARIABLE DATATYPE ="string" DEFAULTVALUE ="" DESCRIPTION ="First error message" ISNULL ="NO" ISPERSISTENT ="NO" NAME ="$s_m_Employees_Data.FirstErrorMsg" USERDEFINED ="NO"/>
        <ATTRIBUTE NAME ="Parameter Filename" VALUE =""/>
        <ATTRIBUTE NAME ="Write Backward Compatible Workflow Log File" VALUE ="NO"/>
        <ATTRIBUTE NAME ="Workflow Log File Name" VALUE ="wf_Employees_data.log"/>
        <ATTRIBUTE NAME ="Workflow Log File Directory" VALUE ="$PMWorkflowLogDir&#x5c;"/>
        <ATTRIBUTE NAME ="Save Workflow log by" VALUE ="By runs"/>
        <ATTRIBUTE NAME ="Save workflow log for these runs" VALUE ="0"/>
        <ATTRIBUTE NAME ="Service Name" VALUE =""/>
        <ATTRIBUTE NAME ="Service Timeout" VALUE ="0"/>
        <ATTRIBUTE NAME ="Is Service Visible" VALUE ="NO"/>
        <ATTRIBUTE NAME ="Is Service Protected" VALUE ="NO"/>
        <ATTRIBUTE NAME ="Fail task after wait time" VALUE ="0"/>
        <ATTRIBUTE NAME ="Enable HA recovery" VALUE ="NO"/>
        <ATTRIBUTE NAME ="Automatically recover terminated tasks" VALUE ="NO"/>
        <ATTRIBUTE NAME ="Service Level Name" VALUE ="Default"/>
        <ATTRIBUTE NAME ="Allow concurrent run with unique run instance name" VALUE ="NO"/>
        <ATTRIBUTE NAME ="Allow concurrent run with same run instance name" VALUE ="NO"/>
        <ATTRIBUTE NAME ="Maximum number of concurrent runs" VALUE ="0"/>
        <ATTRIBUTE NAME ="Assigned Web Services Hubs" VALUE =""/>
        <ATTRIBUTE NAME ="Maximum number of concurrent runs per Hub" VALUE ="1000"/>
        <ATTRIBUTE NAME ="Expected Service Time" VALUE ="1"/>
    </WORKFLOW>
</FOLDER>
</REPOSITORY>
</POWERMART>'''