"""
"""
from django.urls import path
from django.contrib.auth import views as auth_views
from django.conf import settings
from django.conf.urls.static import static

from .views import (
    # ...existing imports...
    informatica_generator, generate_informatica, generate_informatica_mapping,generate_new_workflow,
    informatica_map_generator,generate_informatica_workflow, dashboard_informatica_stats,informatica_history_list
    , informatica_downloads_list,informatica_save_api_settings,informatica_get_api_settings, 
    informatica_clear_history,informatica_history_detail, informatica_downloads_stats, informatica_save_preferences
)

urlpatterns = [
    # ...existing patterns...
    path("informatica/", informatica_generator, name="informatica_generator"),
    path("new_workflow/", generate_new_workflow, name="generate_new_workflow"),
    path("informatica/dashboard/downloads/", informatica_downloads_list, name="informatica_downloads_list"),
    path('informatica/downloads/stats/', informatica_downloads_stats,  name='informatica_downloads_stats'),
    path("informatica/new-map", informatica_map_generator, name="informatica_map_generator"),
    path("informatica/generate/", generate_informatica, name="generate_informatica"),
    path("informatica/generate-mapping/", generate_informatica_mapping, name="generate_informatica_mapping"),
    path("informatica/generate-workflow/", generate_informatica_workflow, name="generate_informatica_workflow"),
    path("informatica/stats/", dashboard_informatica_stats, name="dashboard_informatica_stats"),
    path('informatica-save-api-settings/', informatica_save_api_settings, name='informatica_save_api_settings'),
    path('informatica-get-api-settings/', informatica_get_api_settings, name='informatica_get_api_settings'),
    path("inofrmatica/dashboard/history/",  informatica_history_list, name="informatica_history_list"),
    path("informatica/dashboard/history/<int:pk>/",  informatica_history_detail, name="informatica_history_detail"),
    path("informatica/history/clear/", informatica_clear_history, name="informatica_clear_history"),
    path("informatica/save-preferences/", informatica_save_preferences, name="informatica_save_preferences")
]+ static(settings.STATIC_URL, document_root=settings.STATICFILES_DIRS[0])
urlpatterns += static(settings.MEDIA_URL, document_root=settings.MEDIA_ROOT)
