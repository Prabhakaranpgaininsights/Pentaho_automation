# ═══════════════════════════════════════════════════════════════════════════════
# ADD THESE TO YOUR EXISTING urls.py
# ═══════════════════════════════════════════════════════════════════════════════
#
# 1. Add these imports at the top of urls.py:
#
# from .views_qlik_talend import (
#     qlik_generator_page, generate_qlik_files, upload_qlik,
#     talend_generator_page, generate_talend_files, upload_talend,
# )
#
# 2. Add these paths inside urlpatterns = [...]:

from django.urls import path

from .views import (          # ← NEW
    # qlik_generator_page, generate_qlik_files, upload_qlik,
    talend_generator_page, generate_talend_files, upload_talend,talend_login,talend_logout,talend_dashboard,
    dashboard_talend_stats,talend_history_list,talend_save_api_settings,talend_get_api_settings, talend_save_preferences,
    talend_clear_history, talend_history_detail, qvs_generator_page, talend_downloads_list, talend_downloads_stats
)

urlpatterns = [
    path('login/talend/',  talend_login,  name='talend_login'),
    path('talend/dashboard/',  talend_dashboard,  name='talend_dashboard'),
    path('logout/talend/',  talend_logout,  name='talend_logout'),
    path("dashboard/talend-stats/", dashboard_talend_stats, name="dashboard_talend_stats"),
    path("talend/dashboard/history/",  talend_history_list, name="talend_history_list"),
    path('talend-save-api-settings/', talend_save_api_settings, name='talend_save_api_settings'),
    path('talend-get-api-settings/', talend_get_api_settings, name='talend_get_api_settings'),
    path("talend/history/clear/", talend_clear_history, name="talend_clear_history"),
    path("talend/dashboard/history/<int:pk>/",  talend_history_detail, name="talend_history_detail"),
    path("talend/save-preferences/", talend_save_preferences, name="talend_save_preferences"),
    # path("",                  qlik_generator_page,   name="qlik_generator"),
    # path("qlik/generate/",         generate_qlik_files,   name="generate_qlik_files"),
    # path("qlik/upload/",           upload_qlik,           name="upload_qlik"),
    path("talend/dashboard/downloads/",  talend_downloads_list, name="talend_downloads_list"),
    path('talend/downloads/stats/', talend_downloads_stats,  name='talend_downloads_stats'),
    # ── Talend Generator ───────────────────────────────────────────────────
    path("talend/",                talend_generator_page, name="talend_generator"),
    path("talend/qvs_generator/",                qvs_generator_page, name="qvs_generator"),
    path("talend/generate/",       generate_talend_files, name="generate_talend_files"),
    path("talend/upload/",         upload_talend,         name="upload_talend"),

]
