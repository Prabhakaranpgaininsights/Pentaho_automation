"""
"""
from django.urls import path
from django.contrib.auth import views as auth_views
from django.conf import settings
from django.conf.urls.static import static

from .views import (
    # ...existing imports...
    informatica_generator, generate_informatica, generate_informatica_mapping,
    generate_informatica_workflow, dashboard_informatica_stats,
)

urlpatterns = [
    # ...existing patterns...
    path("informatica/", informatica_generator, name="informatica_generator"),
    path("informatica/generate/", generate_informatica, name="generate_informatica"),
    path("informatica/generate-mapping/", generate_informatica_mapping, name="generate_informatica_mapping"),
    path("informatica/generate-workflow/", generate_informatica_workflow, name="generate_informatica_workflow"),
    path("informatica/stats/", dashboard_informatica_stats, name="dashboard_informatica_stats"),
]+ static(settings.STATIC_URL, document_root=settings.STATICFILES_DIRS[0])
urlpatterns += static(settings.MEDIA_URL, document_root=settings.MEDIA_ROOT)
