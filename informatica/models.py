from django.db import models
from django.contrib.auth import get_user_model
from django.conf import settings
import os

User = get_user_model()


class GenerationLog(models.Model):
    """
    One row per generated Informatica file (mapping or workflow), or one
    error row per failed generation attempt.
    """
    filename       = models.CharField(max_length=255)
    file_type      = models.CharField(max_length=20, default="mapping")   # "mapping" | "workflow"
    platform       = models.CharField(max_length=20, default="informatica")
    status         = models.CharField(max_length=10, default="ok")        # "ok" | "error"
    step_count     = models.IntegerField(default=0)
    input_tokens   = models.IntegerField(default=0)
    output_tokens  = models.IntegerField(default=0)
    duration_ms    = models.IntegerField(default=0)
    error_message  = models.TextField(blank=True, null=True)
    created_at     = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-created_at"]

    def __str__(self):
        return f"{self.filename} ({self.file_type}, {self.status})"

    @property
    def total_tokens(self):
        return (self.input_tokens or 0) + (self.output_tokens or 0)

    @property
    def duration_s(self):
        ms = self.duration_ms or 0
        return f"{ms / 1000:.1f}s"


def _informatica_upload_path(instance, filename):
    return os.path.join("informatica_files", instance.file_type, filename)


class GeneratedFile(models.Model):
    """
    A stored, downloadable Informatica artifact (mapping or workflow XML).
    """
    name        = models.CharField(max_length=255)
    file_type   = models.CharField(max_length=20, default="mapping")   # "mapping" | "workflow"
    file        = models.FileField(upload_to=_informatica_upload_path)
    size_bytes  = models.BigIntegerField(default=0)
    source      = models.CharField(max_length=50, default="informatica_generator")
    created_at  = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-created_at"]

    def __str__(self):
        return self.filename()

    def filename(self):
        return f"{self.name}.xml"

    def size_display(self):
        b = self.size_bytes or 0
        if b > 1_048_576:
            return f"{b / 1_048_576:.2f} MB"
        if b > 1024:
            return f"{b / 1024:.1f} KB"
        return f"{b} B"


class UserApiSettings(models.Model):
    """
    Per-user Anthropic API configuration for the Informatica generator.
    """
    user = models.OneToOneField(
        User,
        on_delete=models.CASCADE,
        related_name="informatica_api_settings",
        null=True,
        blank=True,
    )
    api_key = models.CharField(max_length=255, blank=True, default="")
    model = models.CharField(
        max_length=100,
        default=getattr(
            settings,
            "ANTHROPIC_MODEL",
            "claude-sonnet-4-20250514",
        ),
    )
    max_tokens = models.IntegerField(default=16000)
    timeout = models.IntegerField(default=180)

    def __str__(self):
        return f"API settings for {self.user or 'default'}"


class UserPreference(models.Model):
    """
    Singleton-style preference row (matches the pattern used elsewhere in
    this project — id=1 fetched via get_or_create).
    """
    refresh        = models.IntegerField(default=60)
    toast          = models.BooleanField(default=True)
    auto_download  = models.BooleanField(default=True)
    debug          = models.BooleanField(default=False)
    history_limit  = models.IntegerField(default=50)
    folder_name    = models.CharField(max_length=255, blank=True, default="")

    def __str__(self):
        return "Informatica preferences"