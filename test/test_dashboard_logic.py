from dashboard_logic import kpi_level_for_filters


def test_dashboard_filter_combinations_have_kpi_levels():
    all_values = "Tất cả"
    assert kpi_level_for_filters(all_values, all_values, all_values)[0] == "overall"
    assert kpi_level_for_filters("2026-01-01", all_values, all_values)[0] == "day"
    assert kpi_level_for_filters(all_values, "NORTH", all_values)[0] == "region"
    assert kpi_level_for_filters(all_values, all_values, "EXPRESS")[0] == "service_type"
    assert kpi_level_for_filters("2026-01-01", "NORTH", all_values)[0] == "day_region"
    assert kpi_level_for_filters("2026-01-01", all_values, "EXPRESS")[0] == "day_service"
    assert kpi_level_for_filters(all_values, "NORTH", "EXPRESS")[0] == "region_service"
    assert kpi_level_for_filters("2026-01-01", "NORTH", "EXPRESS")[0] == "day_region_service"
