# urls.py
from django.urls import path
from . import views

urlpatterns = [

    # ── Auth ──────────────────────────────────────────────────────────────────
    path('',        views.login_view,  name='login'),
    path('logout/', views.logout_view, name='logout'),

    # ── Dashboard ─────────────────────────────────────────────────────────────
    path('dashboard/', views.dashboard_view, name='dashboard'),

    # ── Inventory ─────────────────────────────────────────────────────────────
    path('inventory/',                       views.inventory_view,          name='inventory'),
    path('inventory/add/',                   views.inventory_add_view,      name='inventory_add'),
    path('inventory/edit/<int:pk>/',         views.inventory_edit_view,     name='inventory_edit'),
    path('inventory/delete/<int:pk>/',       views.inventory_delete_view,   name='inventory_delete'),
    path('inventory/barcode/',               views.inventory_barcode_lookup,name='inventory_barcode'),
    path('inventory/stock-adjust/<int:pk>/', views.inventory_stock_adjust,  name='inventory_stock_adjust'),
    path('inventory/batch/<int:pk>/dnr/', views.batch_dnr_view, name='batch_dnr'),
    path('inventory/stock-codes/search/',            views.stock_code_search_ajax, name='stock_code_search_ajax'),
    path('inventory/stock-codes/create/',            views.stock_code_create,      name='stock_code_create'),
    path('inventory/stock-codes/<int:pk>/update/',   views.stock_code_update,      name='stock_code_update'),
    path('inventory/stock-codes/<int:pk>/delete/',   views.stock_code_delete,      name='stock_code_delete'),
    path('category/<int:pk>/update/', views.category_update_ajax, name='category_update_ajax'),
    path('category/<int:pk>/delete/', views.category_delete_ajax, name='category_delete_ajax'),
    path('inventory/pharmacologic/search/',          views.pharmacologic_search_ajax, name='pharmacologic_search_ajax'),
    path('inventory/pharmacologic/create/',          views.pharmacologic_create_ajax, name='pharmacologic_create_ajax'),
    path('inventory/pharmacologic/<int:pk>/update/', views.pharmacologic_update_ajax, name='pharmacologic_update_ajax'),
    path('inventory/pharmacologic/<int:pk>/delete/', views.pharmacologic_delete_ajax, name='pharmacologic_delete_ajax'),

    
    # ── Dosage Forms ───────────────────────────────────────────────────────────
    path('dosage-forms/search/',          views.dosage_form_search_ajax, name='dosage_form_search_ajax'),
    path('dosage-forms/create/',          views.dosage_form_create,      name='dosage_form_create'),
    path('dosage-forms/<int:pk>/update/', views.dosage_form_update,      name='dosage_form_update'),
    path('dosage-forms/<int:pk>/delete/', views.dosage_form_delete,      name='dosage_form_delete'),

    # ── Medicine search (AJAX) ────────────────────────────────────────────────
    path('api/medicine-search/',    views.medicine_search_ajax,  name='medicine_search_ajax'),
    path('api/category-search/',    views.category_search_ajax,  name='category_search_ajax'),
    path('api/category-create/',    views.category_create_ajax,  name='category_create_ajax'),
    path('api/doctor-search/',    views.doctor_search_ajax,   name='doctor_search_ajax'),
    path('api/doctor-s2-validate/', views.doctor_s2_validate_ajax, name='doctor_s2_validate_ajax'),

    # ── Stock Management ──────────────────────────────────────────────────────
    path('stock/',               views.stock_management_view, name='stock_management'),
    path('stock/in/',            views.stock_in_view,         name='stock_in'),
    path('stock/out/',           views.stock_out_view,        name='stock_out'),
    path('stock/adjust/',        views.stock_adjust_view,     name='stock_adjust'),
    path('stock/medicine-info/',        views.stock_medicine_info, name='stock_medicine_info'),
    path('stock/batch/edit/<int:pk>/',  views.batch_edit_view,     name='batch_edit'),
    path('stock/batch/delete/<int:pk>/',views.batch_delete_view,   name='batch_delete'),

    # ── Dispensing / Sales ────────────────────────────────────────────────────
    path('dispensing/',                  views.dispensing_view,    name='dispensing'),
    path('dispensing/create/',           views.dispensing_create,  name='dispensing_create'),
    path('dispensing/receipt/<int:pk>/', views.dispensing_receipt, name='dispensing_receipt'),

    # ── Suppliers ─────────────────────────────────────────────────────────────
    path('suppliers/',                 views.suppliers_view,       name='suppliers'),
    path('suppliers/add/',             views.supplier_add_view,    name='supplier_add'),
    path('suppliers/edit/<int:pk>/',   views.supplier_edit_view,   name='supplier_edit'),
    path('suppliers/delete/<int:pk>/', views.supplier_delete_view, name='supplier_delete'),
    path('suppliers/toggle/<int:pk>/', views.supplier_toggle_view, name='supplier_toggle'),
    path('suppliers/detail/<int:pk>/', views.supplier_detail_view, name='supplier_detail'),

    # ── Doctors ───────────────────────────────────────────────────────────────
    path('doctors/',                 views.doctors_view,       name='doctors'),
    path('doctors/add/',             views.doctor_add_view,    name='doctor_add'),
    path('doctors/edit/<int:pk>/',   views.doctor_edit_view,   name='doctor_edit'),
    path('doctors/delete/<int:pk>/', views.doctor_delete_view, name='doctor_delete'),
    path('doctors/toggle/<int:pk>/', views.doctor_toggle_view, name='doctor_toggle'),


    # ── Storage Locations (floor plan) ────────────────────────────────────────
    path('storage/',                           views.storage_locations,        name='storage_locations'),
    path('storage/areas/add/',                 views.storage_area_create,      name='storage_area_create'),
    path('storage/areas/edit/<int:pk>/',       views.storage_area_update,      name='storage_area_update'),
    path('storage/areas/delete/<int:pk>/',     views.storage_area_delete,      name='storage_area_delete'),
    path('storage/locations/add/',             views.storage_location_create,  name='storage_location_create'),
    path('storage/locations/edit/<int:pk>/',   views.storage_location_update,  name='storage_location_update'),
    path('storage/locations/delete/<int:pk>/', views.storage_location_delete,  name='storage_location_delete'),
    path('storage/locations/layout/',          views.storage_location_layout,  name='storage_location_layout'),
    path('storage/locations/<int:pk>/medicines/', views.storage_location_medicines, name='storage_location_medicines'),
    path('storage/find/',                      views.storage_find_medicine,    name='storage_find'),
    path('storage/transfer/', views.storage_location_transfer, name='storage_location_transfer'),
    path('storage/locations/<int:pk>/lock/', views.storage_location_lock, name='storage_location_lock'),
    path('storage/location/<int:pk>/stock-in/', views.storage_location_stock_in, name='storage_location_stock_in'),
    path('storage/area/<int:pk>/medicines/', views.storage_area_medicines, name='storage_area_medicines'),

    # ── Returns ───────────────────────────────────────────────────────────────
    path('returns/',                              views.returns_view,            name='returns'),
    path('returns/patient/<str:hpatkey>/items/',  views.return_patient_items,    name='return_patient_items'),
    path('returns/patient/submit/',               views.return_patient_submit,   name='return_patient_submit'),
    path('returns/log/submit/',                   views.return_log_submit,       name='return_log_submit'),
    path('returns/medicine/<int:pk>/batches/',    views.return_medicine_batches, name='return_medicine_batches'),
    path('returns/report/data/',                  views.returns_report_data,     name='returns_report_data'),

    # ── User Management ───────────────────────────────────────────────────────
    path('users/',                   views.user_management_view,    name='user_management'),
    path('users/add/',               views.user_add_view,           name='user_add'),
    path('users/edit/<int:pk>/',     views.user_edit_view,          name='user_edit'),
    path('users/delete/<int:pk>/',   views.user_delete_view,        name='user_delete'),
    path('users/toggle/<int:pk>/',   views.user_toggle_active_view, name='user_toggle_active'),

    # ── Settings ──────────────────────────────────────────────────────────────
    path('settings/', views.settings_view, name='settings'),

    # ── Reports ───────────────────────────────────────────────────────────────
    path('reports/',              views.reports_view,        name='reports'),
    path('reports/export/excel/', views.report_export_excel, name='report_export_excel'),
    path('reports/export/pdf/',   views.report_export_pdf,   name='report_export_pdf'),
    path('reports/consumption/', views.consumption_report, name='consumption_report'),
    path('reports/pdea-register/', views.pdea_register_report, name='pdea_register'),
    path('reports/pdea-register/pdf/',   views.pdea_register_export_pdf,   name='pdea_register_export_pdf'),
    path('reports/pdea-register/excel/', views.pdea_register_export_excel, name='pdea_register_export_excel'),
    path('reports/stock-card/',        views.stock_card_report,       name='stock_card_report'),
    path('reports/stock-card/pdf/',    views.stock_card_export_pdf,   name='stock_card_export_pdf'),
    path('reports/stock-card/excel/',  views.stock_card_export_excel, name='stock_card_export_excel'),
    path('reports/supplies-ledger/',        views.supplies_ledger_report,       name='supplies_ledger_report'),
    path('reports/supplies-ledger/pdf/',    views.supplies_ledger_export_pdf,   name='supplies_ledger_export_pdf'),
    path('reports/supplies-ledger/excel/',  views.supplies_ledger_export_excel, name='supplies_ledger_export_excel'),

    # ── Dispensing Card ───────────────────────────────────────────────────
    path('dispensing/card/', views.dispensing_card_list, name='dispensing_card_list'),
    path('dispensing/card/<path:hpatkey>/', views.dispensing_card_detail, name='dispensing_card_detail'),
    path('dispensing/patient-search/', views.patient_search_ajax, name='patient_search_ajax'),
    path('dispensing/patient/<int:hpatkey>/info/', views.patient_info_ajax,name='patient_info_ajax'),
    path('dispensing/<int:pk>/link-patient/', views.link_patient_to_dispensing, name='link_patient_to_dispensing'),


    # ── Access Management ─────────────────────────────────────────────────────
    path('access/', views.access_management_view, name='access_management'),

]