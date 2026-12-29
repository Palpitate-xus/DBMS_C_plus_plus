#!/usr/bin/env bash
# Shared build configuration for every shell build entry point.
#
# This file intentionally contains configuration and discovery only. The
# caller owns error handling, dependency checks, compilation, and test
# execution policy.

if [[ -n "${DBMS_BUILD_COMMON_LOADED:-}" ]]; then
    return 0 2>/dev/null || exit 0
fi
DBMS_BUILD_COMMON_LOADED=1

dbms_init_build_config() {
    local source_dir="${1:?repository root is required}"
    DBMS_SOURCE_DIR="$source_dir"
    DBMS_MANIFEST="${DBMS_SOURCE_DIR}/cmake/dbms_sources.txt"

    DBMS_PRODUCTION_INCLUDES=(
        -Isrc
        -Isrc/common
        -Isrc/storage
        -Isrc/access
        -Isrc/transaction
        -Isrc/network
        -Isrc/utils
        -Isrc/executor
        -Isrc/commands
        -Isrc/interfaces
        -Isrc/parser
        -Isrc/catalog
        -Isrc/expression
        -Isrc/replication
        -Isrc/process
    )
    DBMS_TEST_INCLUDES=("${DBMS_PRODUCTION_INCLUDES[@]}" -Itests)
    DBMS_E2E_TESTS=(tests/postgres_protocol_test.py tests/window_e2e_test.py tests/inherit_only_e2e_test.py tests/explain_analyze_e2e_test.py tests/unnest_e2e_test.py tests/timestamptz_e2e_test.py tests/multijoin_e2e_test.py tests/div14_feature_gate_test.py)
    DBMS_E2E_TESTS+=(tests/scram_libpq_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/review_sql_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_page_compaction_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/vacuum_relation_options_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/maintenance_progress_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/numeric_square_root_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/numeric_exponential_default_restart_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/numeric_log_default_restart_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/numeric_log_constant_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/date_bin_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/date_trunc_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/generate_series_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_typeof_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/enum_array_catalog_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/protocol_parameter_type_identity_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/version_function_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/text_search_catalog_identity_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/quoted_type_identity_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/drop_routine_qualified_name_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/procedure_namespace_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_function_arity_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/insert_values_syntax_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/dml_required_keywords_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/delete_only_qualified_returning_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/between_predicate_type_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/window_null_order_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/window_groups_unbounded_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/window_exact_accumulator_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/window_ntile_distribution_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/window_numeric_partition_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/window_declared_comparison_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/window_legacy_result_order_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/window_ntile_argument_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/window_signed_offset_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/window_internal_namespace_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/window_frame_boundaries_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/window_indexed_frames_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/temporal_window_range_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/zoned_window_range_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/window_frame_initialization_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/order_by_duplicate_alias_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/window_aggregate_arguments_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/schema_namespace_atomicity_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/enum_namespace_owner_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_integer_cast_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_integer_cast_descriptor_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_type_modifier_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/insert_select_interval_context_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/missing_parameter_priority_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bytea_declared_identity_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/window_array_aggregate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/window_routine_identity_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/scalar_signature_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/generic_stored_signature_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/custom_scalar_routine_declaration_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/composite_type_catalog_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/composite_row_value_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/composite_field_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/composite_expansion_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/composite_argument_expansion_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/composite_comparison_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_composite_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/composite_field_update_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/named_record_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/composite_layout_ddl_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/composite_attribute_batch_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_composite_append_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_composite_drop_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_composite_nested_evolution_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_record_array_subscript_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_record_array_evolution_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_array_projection_demand_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_record_index_dependencies_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_record_array_comparison_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_record_array_unique_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_record_array_key_probe_fault_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_record_array_point_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_record_array_lock_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_record_array_list_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_record_array_mutation_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/domain_drop_target_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/composite_namespace_owner_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/whole_scalar_parameter_inference_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/binary_builtin_array_parameter_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/binary_array_roundtrip_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/array_cast_namespace_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/encoding_boundaries_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/simple_query_raw_syntax_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/simple_query_runtime_result_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/qualified_scalar_parse_validation_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/array_position_typed_equality_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/array_inspection_projection_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/array_positions_typed_equality_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/string_length_signature_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/float8_scalar_signature_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/float_overload_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/float_overload_default_restart_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/angle_conversion_range_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/trigonometric_subnormal_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/degree_trigonometry_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/floating_value_subnormal_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/floating_integer_cast_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/real_widening_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/real_widening_power_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/integral_rounding_result_type_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/round_result_type_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/mod_result_domain_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/abs_integer_bounds_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/database_independent_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/restore_parameter_status_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/maintenance_restore_poll_test.py)
    DBMS_E2E_TESTS+=(tests/default_value_role_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/view_replacement_contract_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/alter_view_check_option_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/read_only_view_writes_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/indexed_view_reads_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/matview_insert_source_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/logical_tuple_encoding_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/publication_tables_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/empty_publication_insert_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/relation_lock_modes_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/unordered_window_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/nth_value_default_peer_frame_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/integer_unknown_comparison_preparation_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/integer_reverse_comparison_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/quoted_range_column_projection_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_array_constructor_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/character_array_constructor_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/array_constructor_typmod_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/array_concat_implicit_typmod_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/cast_declaration_modifier_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_common_type_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_array_cast_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/array_function_common_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/array_column_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/values_bit_result_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/values_declaration_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/values_character_result_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/temporal_value_cast_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/temporal_cast_descriptor_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/timetz_binary_result_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/timetz_precision_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/timetz_storage_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/timetz_index_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/timetz_range_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/timetz_ordered_page_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/quoted_bit_column_predicate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_comparison_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_unknown_comparison_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_group_comparison_cli_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_stored_literal_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_literal_operand_type_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/literal_in_frontend_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_index_literal_type_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_predicate_routine_type_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_unknown_mixed_list_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_mixed_list_admission_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_unknown_mixed_list_length_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_text_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_scalar_unknown_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_scalar_parameter_source_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_scalar_parameter_effects_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_reverse_comparison_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/scalar_sql_null_predicate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/scalar_sql_null_preparation_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_text_parameter_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_compact_list_type_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_between_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_between_parameter_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_between_parameter_position_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_between_cast_parameter_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_between_demand_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_between_demand_parameter_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/parameter_input_origin_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/parameter_origin_correlated_child_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/integer_between_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/integer_between_parameter_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/integer_between_parse_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/between_result_type_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/boolean_character_cast_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/typename_constants_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/declared_type_boundaries_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/named_fixed_type_default_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/internal_char_declared_type_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/internal_char_operations_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/internal_char_comparison_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/internal_char_concat_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/boolean_text_concat_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/declared_type_default_labels_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/declared_type_default_labels_describe_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/declared_type_physical_catalog_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/cold_builtin_operator_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/interval_cast_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/builtin_range_catalog_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/owned_type_catalog_query_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/regtype_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/regtype_cast_graph_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/regtype_array_graph_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/regtype_identity_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/regtype_direct_projection_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/array_domain_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/derived_array_domain_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/array_domain_join_using_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/regclass_direct_projection_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/regtype_inherited_projection_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/inherited_table_source_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/inheritance_adjacency_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/inherited_group_sort_spill_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/distinct_grouping_sets_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/composed_grouping_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/composed_group_spill_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/grouped_window_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/window_payload_spill_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/anonymous_record_array_sort_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/anonymous_compound_set_equality_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/distinct_on_order_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/inherited_table_write_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/inherited_temporary_visibility_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/inherited_table_write_trigger_order_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/inherited_table_write_trigger_condition_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/inherited_delete_trigger_condition_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/trigger_delete_statement_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/trigger_delete_row_transition_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/trigger_insert_transition_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/trigger_insert_row_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/trigger_search_path_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/trigger_update_row_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/trigger_nested_insert_transition_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/trigger_update_transition_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/trigger_transition_generated_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/inherited_trigger_transition_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/trigger_transition_alias_scope_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/trigger_transition_definition_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/trigger_transition_statement_boundaries_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/delete_page_batch_recovery_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/qualified_inheritance_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_inherits_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/psql_catalog_discovery_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_access_method_catalog_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_cast_catalog_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/format_type_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/column_default_expression_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/object_description_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_collation_catalog_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_foreign_key_catalog_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_get_indexdef_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_index_catalog_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_index_vectors_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/catalog_declaration_snapshot_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_index_predicate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_index_attribute_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/primary_index_catalog_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/primary_key_catalog_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/catalog_oid_join_filter_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_partition_ancestors_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_roles_catalog_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/array_subquery_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/wide_table_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/inherited_nested_source_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/regtype_materialization_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/planned_constant_cells_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/regtype_identifier_output_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/declared_modifier_owner_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/named_array_modifier_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/unconstrained_named_array_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/nullable_character_array_cast_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/prepared_primitive_assignment_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/cte_clause_boundary_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/cte_relation_scope_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/recursive_cte_type_declaration_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/cte_prepared_owner_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/sql_function_query_body_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/group_having_column_identity_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/having_and_identifier_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/having_boolean_context_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/limit_with_ties_syntax_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/interval_field_type_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/interval_field_literal_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/interval_column_modifier_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/numeric_column_modifier_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/scientific_numeric_literal_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/scientific_numeric_arithmetic_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/numeric_gcd_lcm_type_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/width_bucket_boundaries_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/numeric_text_arithmetic_binding_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/scientific_numeric_column_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/row_constructor_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/sql_value_keyword_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/prepared_global_aggregate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/prepared_integer_reduction_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/prepared_numeric_reduction_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/cte_inherited_comparison_owner_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/cte_duplicate_name_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/cte_stored_query_namespace_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/plpgsql_select_into_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/domain_ancestry_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/domain_default_lifecycle_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/domain_default_transaction_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/command_domain_lookup_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/update_domain_default_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/update_domain_default_transaction_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/domain_foreign_key_base_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/plpgsql_query_binding_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/plpgsql_select_into_execution_demand_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/plpgsql_repeated_read_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/plpgsql_for_shadow_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/plpgsql_case_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/plpgsql_literal_assignment_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/plpgsql_mutation_found_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/plpgsql_quoted_scalar_binding_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/plpgsql_collation_label_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/plpgsql_timezone_operand_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/plpgsql_distinct_operand_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/distinct_source_query_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/null_safe_join_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/join_collation_role_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/join_extract_field_role_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/integer_arithmetic_width_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/unary_overflow_sqlstate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/unary_builtin_binding_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/interval_format_sign_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/interval_calendar_order_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/unary_interval_value_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/prepared_read_root_planning_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/prepared_parameter_index_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/integer_join_prefilter_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/oid_equality_join_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/integer_cast_join_demand_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/oid_column_storage_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/oid_column_recovery_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/oid_range_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/oid_ordered_page_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/dml_integer_prefilter_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/explain_root_constant_planning_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/dml_explain_execution_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/insert_default_planning_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/insert_default_prepared_phase_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/enum_empty_label_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/enum_empty_hash_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/enum_comparison_binding_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/aggregate_argument_expression_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/enum_aggregate_argument_binding_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/aggregate_result_root_owner_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/protocol_metadata_session_scope_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/binary_float_parameter_roundtrip_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/array_binary_result_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/oid_binary_result_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/oid_allocation_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/table_row_type_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/table_row_type_recovery_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/toast_catalog_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/toast_catalog_recovery_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/interval_binary_result_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/interval_binary_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/interval_cast_typmod_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/interval_cast_context_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/interval_justify_sign_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/interval_extract_semantics_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/temporal_part_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/interval_extract_effect_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/time_binary_result_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/time_input_normalization_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/time_precision_value_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/time_precision_grammar_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/time_excess_precision_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/time_binary_parameter_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/timestamptz_binary_timezone_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/timestamp_binary_microsecond_parameter_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/timestamptz_returning_timezone_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/temporal_heap_microseconds_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/temporal_order_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/temporal_index_page_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/date_trunc_index_range_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/date_trunc_expression_index_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/partial_btree_scan_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/unique_partial_index_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/partial_conflict_target_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/partial_unique_integer_probe_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/partial_unique_integer_batch_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/mixed_timestamp_comparison_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/mixed_timestamp_index_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/date_index_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/ordered_prefix_page_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/row_cursor_page_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/filtered_btree_page_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/ordered_page_projection_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/ordered_page_null_bitmap_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/temporal_heap_microseconds_cli_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/temporal_column_precision_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/date_cycle_inverse_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/timestamp_binary_result_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/physical_attribute_length_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/type_alias_projection_metadata_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/floating_arithmetic_width_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/arithmetic_result_type_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/temporal_arithmetic_result_type_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/expression_quoted_row_binding_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/scalar_argument_expression_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/table_arithmetic_typed_bridge_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/array_concat_typed_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/physical_array_protocol_descriptor_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/array_element_typmod_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/alter_array_type_envelope_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/permanent_array_type_rewrite_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/explicit_array_bounds_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/array_position_empty_null_start_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/delete_exception_owner_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/delete_bound_returning_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/insert_update_returning_subquery_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/conflict_where_boolean_context_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/update_source_bound_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/physical_array_element_descriptor_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/routine_array_signature_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/domain_function_arguments_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/qualified_routine_frontend_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/routine_creation_path_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/prepared_srf_unknown_input_known_gap.py)
    DBMS_E2E_TESTS+=(tests/prepared_srf_host_ownership_known_gap.py)
    DBMS_E2E_TESTS+=(tests/search_path_transaction_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/search_path_routine_scope_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/prepared_srf_search_path_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/physical_column_origin_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/table_range_alias_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/view_trigger_typed_values_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/view_command_tag_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/ordinary_view_column_origin_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/writable_view_projection_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/view_check_option_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/temporal_view_materialization_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/trigger_nested_result_isolation_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/trigger_diagnostic_channel_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/table_extract_quoted_operand_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/table_character_cast_describe_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/quoted_arithmetic_describe_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/scalar_limit_zero_effects_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/aggregate_arithmetic_scope_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/aggregate_expression_scope_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/boolean_aggregate_expression_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/show_parallel_workers_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/boolean_aggregate_distinct_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/aggregate_result_type_describe_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/fetch_clause_boundary_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/scalar_fetch_ties_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/prepared_exists_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/fetch_signed_count_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/prepared_text_parameter_width_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/typed_null_bind_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/subquery_sqlstate_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/scalar_projection_cardinality_sqlstate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/composite_not_in_null_semantics_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/composite_not_in_order_by_nulls_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/sql_literal_preservation_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/table_lexical_predicate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pattern_predicate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pattern_predicate_priority_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pattern_unicode_known_gap.py)
    DBMS_E2E_TESTS+=(tests/pattern_unicode_adjacent_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/legacy_sql_pattern_consumers_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/boolean_literal_boundary_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/limit_offset_boundary_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/sql_whitespace_boundary_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/quoted_alias_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/fromless_structured_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/derived_type_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/lateral_scope_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/materialized_lateral_composition_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/where_function_scope_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_function_where_execution_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/ordinary_scalar_where_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_function_order_execution_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/ordinary_scalar_order_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/prepared_topn_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/table_scan_effect_snapshot_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/physical_limit_demand_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bound_row_count_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/sort_spill_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/work_mem_session_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/typed_sort_spill_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/sort_mixed_width_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/set_sort_spill_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/set_sort_integer_key_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/values_query_clause_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/table_query_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/enum_result_descriptor_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/values_count_expression_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/global_count_expression_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_column_count_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/table_sample_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/grouped_primary_key_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/query_root_fetch_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/global_count_binding_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/prepared_window_host_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_protocol_prepared_window_input_keys.py)
    DBMS_E2E_TESTS+=(tests/interval_division_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/prepared_window_order_demand_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/window_integer_key_cache_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/prepared_window_result_sharing_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/values_count_type_modifier_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/quantified_query_demand_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/projectset_quantified_execution_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/scalar_subquery_sort_slot_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/aggregate_order_role_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/with_scalar_subquery_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/plpgsql_raise_sqlstate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_function_quoted_range_scope_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/materialized_alias_scope_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/materialized_factor_boundary_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/window_type_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/join_type_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/self_join_range_identity_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/join_quoted_projection_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/dml_command_tag_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/dml_cte_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/transaction_isolation_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/transaction_chain_read_only_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/transaction_chain_block_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/chained_abort_read_only_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/redundant_begin_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/savepoint_read_only_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/isolation_idempotent_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/transaction_begin_grammar_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/extended_protocol_error_abort_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/ordered_begin_modes_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/query_snapshot_characteristics_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/leading_query_comments_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/nested_sql_comments_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/continued_string_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/unicode_escape_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/integer_bitwise_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/unterminated_sql_comment_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/fromless_quoted_syntax_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/extended_quoted_alias_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/constant_boolean_predicate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/unterminated_sql_literal_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/mixed_query_implicit_lifecycle_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/show_transaction_isolation_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/not_deferrable_characteristic_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/set_transaction_modes_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/table_structured_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/projected_text_order_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/table_case_ast_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/scalar_function_order_structured_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/values_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/set_operation_structured_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/set_operation_type_metadata_known_gap.py)
    DBMS_E2E_TESTS+=(tests/set_operation_clause_ownership_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/sequence_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/sequence_relation_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/sequence_ddl_rollback_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/sequence_alter_sqlstate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bit_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/network_types_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/macaddr_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/inet_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/network_value_conversion_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/geometric_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/xml_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/prepared_statement_lifecycle_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/execute_argument_syntax_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/numeric_scale_function_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/numeric_trim_scale_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/gcd_lcm_integer_range_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/gcd_lcm_signature_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/factorial_signature_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/sequence_command_tag_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/sequence_duplicate_sqlstate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/temp_sequence_lifecycle_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/sequence_notice_metadata_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bind_portal_lifecycle_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bind_planning_phase_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/portal_output_format_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/portal_savepoint_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/portal_savepoint_errors_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/portal_snapshot_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/portal_ddl_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/portal_ddl_conflicts_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/portal_bound_range_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/prepared_result_revalidation_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/integer_parameter_cast_index_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/integer_cast_range_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/cast_projection_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/temporary_view_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/numeric_binary_zero_scale_known_gap.py)
    DBMS_E2E_TESTS+=(tests/sql_execute_argument_once_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/sql_prepared_page_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/copy_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/statement_timeout_tls_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/copy_error_lock_release_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/copy_integer_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/copy_file_batch_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/copy_query_file_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/copy_output_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/copy_text_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/copy_encoding_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/copy_data_batch_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/copy_insert_statement_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/copy_where_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/copy_heap_batch_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/statement_syntax_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/copy_binary_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/copy_binary_array_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/copy_binary_geometry_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/copy_binary_network_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/copy_binary_domain_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bigint_minimum_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/exact_sum_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/matview_refresh_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/materialized_view_dml_target_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/create_database_options_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/tablespace_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/comment_security_label_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/merge_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/with_merge_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/merge_inherited_source_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/merge_inherited_target_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/merge_trigger_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/merge_repeated_target_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/trigger_delete_result_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/update_delete_from_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/unique_update_batch_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/returning_old_new_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/check_add_validation_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/insert_omitted_null_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/insert_bloom_batch_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/update_bloom_batch_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/specialized_index_batch_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/function_result_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/routine_catalog_recovery_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/routine_overload_identity_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/routine_body_metadata_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/procedure_replace_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/gap_progress_test.py tests/pg_diff_runner_test.py)
    DBMS_E2E_TESTS+=(tests/build_cache_routing_test.py)
    DBMS_E2E_TESTS+=(tests/main_build_incremental_test.py)
    DBMS_E2E_TESTS+=(tests/e2e_binary_routing_test.py)
    DBMS_E2E_TESTS+=(tests/version_consistency_test.py)
    DBMS_E2E_TESTS+=(tests/documentation_status_test.py)
    DBMS_E2E_TESTS+=(tests/compatibility_contract_test.py)
    DBMS_E2E_TESTS+=(tests/data_directory_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/advisory_lock_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/advisory_function_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/advisory_deadlock_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/for_share_nowait_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/row_lock_timeout_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/row_lock_deadlock_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/dml_row_lock_timeout_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/dml_row_deadlock_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/dml_lock_error_savepoint_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/subtransaction_error_lock_release_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/for_update_insert_gap_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/table_lock_timeout_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/transaction_begin_error_state_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/extended_literal_transaction_demand_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/row_description_literal_source_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/transaction_select_table_lock_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/transaction_ddl_upgrade_timeout_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/drop_database_idle_connection_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/alter_database_rename_connection_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/alter_database_rename_trailing_tokens_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/alter_table_rename_preflight_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/alter_table_if_exists_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/alter_view_rename_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/alter_view_rename_column_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/alter_view_set_schema_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/database_options_atomic_write_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/database_options_concurrent_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/database_options_read_failure_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/database_directory_guard_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/txnid_recovery_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/index_wal_recovery_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/alter_table_set_schema_guard_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/rename_schema_guard_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/index_corruption_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/missing_index_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/primary_key_plan_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/primary_key_range_mutation_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/long_text_primary_key_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/primary_key_full_value_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/composite_primary_key_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/composite_primary_lookup_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/composite_primary_range_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_literal_filter_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/integer_heap_filter_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_boolean_filter_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/page_filter_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/text_aggregate_batch_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/composite_primary_mutation_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/dml_returning_describe_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/plan_cache_invalidation_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/missing_memory_index_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bitmap_explain_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/explain_json_options_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/explain_json_cache_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/explain_json_analyze_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/integer_index_plan_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/secondary_key_select_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/explain_timing_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/typed_index_plan_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/integer_numeric_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/integer_index_write_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/explain_between_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/explain_boolean_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/unknown_relation_rows_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/analyze_native_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/legacy_forced_analyze_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/explain_relation_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/explain_typed_execution_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/explain_publication_cli_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/analyze_null_statistics_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/analyze_typed_statistics_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/quoted_from_comma_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_stats_histogram_extent_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/typed_statistics_mcv_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/numeric_index_key_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/explain_join_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/typed_count_distinct_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/typed_group_key_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/generated_column_kind_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/group_distinct_filter_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/aggregate_filter_clause_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/typed_select_distinct_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/typed_select_distinct_cli_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/native_distinct_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/native_projection_result_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/index_scan_full_value_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/empty_index_equality_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/coalesce_predicate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/scalar_common_result_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/float8_output_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/nonstrict_predicate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/numeric_zero_scale_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/integer_index_recheck_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/expression_null_predicate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/fromless_expression_header_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/select_projection_terminator_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/numeric_division_scale_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/numeric_cast_division_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/quoted_from_whitespace_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/timezone_expression_header_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/timezone_set_to_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/timezone_default_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/timezone_set_grammar_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/timetz_postfix_projection_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/typed_interval_range_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/interval_arithmetic_range_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/interval_storage_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/interval_input_sqlstate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/interval_insert_select_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/insert_select_preflight_priority_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/insert_width_input_priority_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/insert_conflict_binding_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/plpgsql_query_destination_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/returning_transition_binding_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/versioned_update_binding_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/returning_array_metadata_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/with_returning_transition_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/case_common_type_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/simple_case_equality_prepared_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/simple_case_null_constant_demand_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/values_common_type_binding_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/prepared_projection_label_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/ordinary_case_prepared_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/fromless_select_execution_demand_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/case_else_projection_label_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/case_integer_literal_binding_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/geometric_typed_literal_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/geometric_delimiter_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/geometric_cast_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/geometric_equality_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/distinct_equality_operator_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/interval_with_dml_input_sqlstate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/with_primary_dml_execution_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/with_dml_range_namespace_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/with_multisource_dml_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/with_multisource_dml_boundary_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/ordinary_quantified_dml_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/quantified_qualification_planning_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/prepared_union_all_execution_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/with_physical_child_restart_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/prepared_unknown_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/arithmetic_predicate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/cast_child_header_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/unique_prefix_collision_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/legacy_index_prefix_recheck_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/numeric_truncated_quotient_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/truncate_command_tag_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/truncate_trigger_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/compact_rhs_sql_boundary_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/update_computed_predicate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/update_typed_predicate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/update_quoted_target_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/update_duplicate_target_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/update_typed_execution_matrix_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/signed_dml_predicate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/drop_table_list_syntax_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/drop_multiple_tables_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/drop_multiple_fk_group_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/foreign_key_insert_sqlstate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/foreign_key_definition_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/foreign_key_full_value_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/insert_select_null_bitmap_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/insert_select_conflict_clause_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/insert_select_conflict_owner_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/sequence_rollback_identity_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/alter_sequence_quoted_options_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/truncate_owned_sequence_restart_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/long_default_expression_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/serial_owned_sequence_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/temp_serial_owned_sequence_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/temp_prepared_access_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/temp_alter_column_catalog_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_temp_missing_index_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/discard_temp_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/discard_all_pending_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/to_char_currency_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/to_char_zero_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/to_char_exact_rounding_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/cast_explicit_alias_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_class_query_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_class_lookup_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/information_schema_attributes_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/information_schema_sequences_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_sequences_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/quoted_virtual_catalog_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/namespace_catalog_source_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_stat_activity_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/statement_timeout_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/timeout_settings_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/session_setting_functions_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/wal_position_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/wal_compression_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/wal_position_array_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/array_fill_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/array_sort_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/array_range_sort_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/range_array_storage_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/projected_update_toast_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/statement_timeout_cli_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_catalog_unavailable_sqlstate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/order_by_terminator_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/table_literal_comment_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/temp_index_catalog_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/disconnect_temp_ddl_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/table_dollar_literal_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/table_literal_boundary_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/serial_explicit_null_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/conflicting_nullability_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/foreign_key_modify_sqlstate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/commit_failure_recovery_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/cold_start_transaction_backup_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/ordinary_create_transaction_crash_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/stored_function_atomicity_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/read_owner_index_snapshot_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/correlated_primary_read_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/index_residual_execution_once_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/autocommit_deferred_constraint_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/autocommit_returning_deferred_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/foreign_key_empty_text_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/quoted_constraint_columns_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/quoted_column_predicate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/foreign_key_self_insert_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/foreign_key_statement_visibility_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/incoming_foreign_key_discovery_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/incoming_foreign_key_index_protocol_e2e_test.py tests/incoming_foreign_key_lock_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/foreign_key_set_default_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/foreign_key_match_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/cli_error_recovery_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/no_fake_compat_objects_test.py)
    DBMS_E2E_TESTS+=(tests/compat_fallback_registry_test.py)
    DBMS_E2E_TESTS+=(tests/replication_slot_persistence_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_settings_query_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/set_parameter_identity_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/show_guc_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/quoted_set_parameter_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/search_path_values_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/search_path_default_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/set_qualified_target_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/qualified_projection_routine_identity_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/quoted_unqualified_scalar_projection_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/abs_column_identity_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/computed_query_host_metadata_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/ordinary_aggregate_identity_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/ordinary_aggregate_order_keys_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/repeat_empty_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/strpos_signature_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/character_code_signature_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/starts_with_signature_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/cte_window_owner_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/nested_window_projection_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/derived_with_dispatch_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/readonly_temp_target_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/reverse_linear_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/replace_linear_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/translate_index_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/split_part_bounded_memory_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/regexp_split_boundaries_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/utf8_split_linear_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/trim_keyword_identity_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bytea_hex_sqlstate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bytea_input_grammar_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/quoted_function_label_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/quoted_catalog_scalar_descriptor_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/concat_result_declaration_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/jsonb_concat_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/jsonb_input_codec_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/tsvector_concat_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/tsvector_input_codec_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/qualified_table_grant_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/qualified_relation_length_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/table_schema_move_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/catalog_physical_relation_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/table_privilege_list_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/table_grant_scope_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/column_grant_expression_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/boolean_predicate_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/table_grant_authority_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/truncate_privilege_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/ordinary_case_function_label_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/quoted_function_result_label_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/name_binary_result_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/name_column_ddl_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/name_input_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/current_schema_projection_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/current_schema_demand_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/trim_signature_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/overlay_boundary_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/text_case_locale_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/bound_dml_query_children_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/on_conflict_constraint_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/checksum_verification_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/analyzed_array_auto_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/analyzed_range_auto_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/analyzed_scalar_auto_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/equality_scan_cost_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/planner_session_settings_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/like_prefix_scan_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/analyzed_planner_statistics_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/gist_read_owner_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/index_build_null_owner_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/brin_typed_scan_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/brin_maintenance_options_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/reindex_access_methods_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/reindex_index_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/gist_empty_key_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/gist_empty_legacy_file_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/constraint_not_valid_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/multilob_storage_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/variable_row_corruption_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/pg_stats_source_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/planner_relation_metadata_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/identity_conflict_default_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/system_catalog_metadata_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/config_reload_concurrency_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/standalone_utility_protocol_e2e_test.py)
    DBMS_E2E_TESTS+=(tests/soak_verification_test.py)
    DBMS_E2E_TESTS+=(tests/test_registration_inventory_test.py)
    DBMS_CXXFLAGS=(-std=c++17 -O2 -pthread -Wall -Wextra)
    DBMS_LDFLAGS=(-pthread)

    if pkg-config --exists openssl 2>/dev/null; then
        DBMS_HAS_OPENSSL=1
        DBMS_TLS_SOURCE="src/network/TLSWrapper.cpp"
        DBMS_CXXFLAGS+=(-DHAS_OPENSSL=1)
        DBMS_LDFLAGS+=(-lssl -lcrypto)
        DBMS_TLS_STATUS="OpenSSL detected, TLS support enabled"
    else
        DBMS_HAS_OPENSSL=0
        DBMS_TLS_SOURCE="src/network/TLSWrapper_stub.cpp"
        DBMS_TLS_STATUS="OpenSSL not found, using TLS stub (plain TCP)"
    fi

    if pkg-config --exists zlib 2>/dev/null; then
        DBMS_HAS_ZLIB=1
        DBMS_CXXFLAGS+=(-DHAS_ZLIB=1)
        DBMS_LDFLAGS+=(-lz)
        DBMS_ZLIB_STATUS="zlib detected, TOAST compression enabled"
    else
        echo "[build] zlib is required for production TOAST compression" >&2
        return 1
    fi

    if ! pkg-config --exists icu-i18n 2>/dev/null; then
        echo "[build] ICU i18n is required for named timezone rules" >&2
        return 1
    fi
    DBMS_CXXFLAGS+=(-DHAS_ICU=1)
    local icu_cflags icu_libs
    read -r -a icu_cflags <<< "$(pkg-config --cflags icu-i18n)"
    read -r -a icu_libs <<< "$(pkg-config --libs icu-i18n)"
    DBMS_CXXFLAGS+=("${icu_cflags[@]}")
    DBMS_LDFLAGS+=("${icu_libs[@]}")

    mapfile -t DBMS_MANIFEST_SOURCES < <(
        sed '/^[[:space:]]*#/d;/^[[:space:]]*$/d' "$DBMS_MANIFEST"
    )
}

dbms_main_sources() {
    DBMS_MAIN_SOURCES=("${DBMS_MANIFEST_SOURCES[@]}" "$DBMS_TLS_SOURCE")
}

dbms_main_needs_rebuild() {
    local binary="${DBMS_SOURCE_DIR}/dbms_main"
    local stamp="${DBMS_SOURCE_DIR}/build/.dbms_main-build-config.sha256"
    local source header

    [[ ! -x "$binary" ]] && return 0
    [[ ! -f "$stamp" || "$(<"$stamp")" != "$(dbms_cache_signature)" ]] && return 0
    [[ "${DBMS_MANIFEST}" -nt "$binary" ]] && return 0
    [[ "${DBMS_SOURCE_DIR}/scripts/build_common.sh" -nt "$binary" ]] && return 0

    for source in "${DBMS_MAIN_SOURCES[@]}"; do
        [[ ! -f "${DBMS_SOURCE_DIR}/build/main_obj/${source}.o" ]] && return 0
        [[ "${DBMS_SOURCE_DIR}/${source}" -nt "$binary" ]] && return 0
    done
    while IFS= read -r header; do
        [[ "$header" -nt "$binary" ]] && return 0
    done < <(find "${DBMS_SOURCE_DIR}/src" -type f \( -name '*.h' -o -name '*.hpp' -o -name '*.inc' \) -print)
    return 1
}

dbms_main_compile_signature() {
    {
        command -v g++
        g++ -dumpfullversion -dumpversion
        printf '%s\n' "${DBMS_CXXFLAGS[@]}"
        printf '%s\n' "${DBMS_PRODUCTION_INCLUDES[@]}"
        local header
        while IFS= read -r header; do
            sha256sum -- "$header"
        done < <(find "${DBMS_SOURCE_DIR}/src" -type f \( -name '*.h' -o -name '*.hpp' -o -name '*.inc' \) -print | sort)
    } | sha256sum | awk '{print $1}'
}

dbms_main_object_signature() {
    local source="${1:?source is required}"
    local compile_signature="${2:?compile signature is required}"
    {
        printf '%s\n' "$compile_signature" "$source"
        sha256sum -- "${DBMS_SOURCE_DIR}/${source}"
    } | sha256sum | awk '{print $1}'
}

dbms_build_main() {
    local binary="${DBMS_SOURCE_DIR}/dbms_main"
    local stamp="${DBMS_SOURCE_DIR}/build/.dbms_main-build-config.sha256"
    local temporary_binary="${DBMS_SOURCE_DIR}/build/.dbms_main.tmp.$$"

    mkdir -p "${DBMS_SOURCE_DIR}/build"
    if ! dbms_main_needs_rebuild; then
        echo "[build] dbms_main is up to date"
        return 0
    fi

    local initial_signature compile_signature source object object_stamp
    local expected_signature temporary_object
    local -a objects=()
    initial_signature="$(dbms_cache_signature)"
    compile_signature="$(dbms_main_compile_signature)"
    for source in "${DBMS_MAIN_SOURCES[@]}"; do
        object="${DBMS_SOURCE_DIR}/build/main_obj/${source}.o"
        object_stamp="${object}.sha256"
        expected_signature="$(dbms_main_object_signature "$source" "$compile_signature")"
        mkdir -p -- "$(dirname "$object")"
        if [[ ! -f "$object" || ! -f "$object_stamp" ||
              "$(<"$object_stamp")" != "$expected_signature" ]]; then
            temporary_object="${object}.tmp.$$"
            echo "[build] Compiling ${source}"
            if ! (cd "${DBMS_SOURCE_DIR}" &&
                g++ "${DBMS_CXXFLAGS[@]}" "${DBMS_PRODUCTION_INCLUDES[@]}" \
                    -c "$source" -o "$temporary_object"); then
                rm -f -- "$temporary_object"
                echo "[build] Production object compilation failed: ${source}" >&2
                return 1
            fi
            if [[ "$(dbms_main_object_signature "$source" "$compile_signature")" != "$expected_signature" ]]; then
                rm -f -- "$temporary_object"
                echo "[build] Source changed during compilation: ${source}" >&2
                return 1
            fi
            mv -f -- "$temporary_object" "$object"
            printf '%s\n' "$expected_signature" > "${object_stamp}.tmp.$$"
            mv -f -- "${object_stamp}.tmp.$$" "$object_stamp"
        fi
        objects+=("$object")
    done
    if [[ "$(dbms_cache_signature)" != "$initial_signature" ]]; then
        echo "[build] Inputs changed during compilation" >&2
        return 1
    fi
    echo "[build] Linking production binary..."
    if ! g++ "${objects[@]}" -o "$temporary_binary" "${DBMS_LDFLAGS[@]}"; then
        rm -f -- "$temporary_binary"
        echo "[build] Production binary link failed" >&2
        return 1
    fi
    if [[ "$(dbms_cache_signature)" != "$initial_signature" ]]; then
        rm -f -- "$temporary_binary"
        echo "[build] Inputs changed during linking" >&2
        return 1
    fi
    if ! mv -f -- "$temporary_binary" "$binary"; then
        rm -f -- "$temporary_binary"
        echo "[build] Could not publish production binary" >&2
        return 1
    fi
    printf '%s\n' "$initial_signature" > "${stamp}.tmp"
    if ! mv -f -- "${stamp}.tmp" "$stamp"; then
        rm -f -- "${stamp}.tmp"
        echo "[build] Could not publish production build stamp" >&2
        return 1
    fi
    echo "[build] Success: ./dbms_main"
}

dbms_run_isolated_test() {
    local name="${1:?test name is required}"
    local binary="${2:?test binary is required}"
    local work_dir
    local status=0

    work_dir="$(mktemp -d "${TMPDIR:-/tmp}/dbms-test-${name}.XXXXXX")" || return 1
    # The cwd alone does not override an inherited DBMS_DATA_DIR. Set it
    # before the child starts (including C++ global initialization), without
    # changing the caller's environment or selecting any caller-owned root.
    (cd "$work_dir" && DBMS_DATA_DIR=. "$binary") || status=$?
    if ! rm -rf -- "$work_dir"; then
        echo "[test-build] Could not clean isolated directory: ${work_dir}" >&2
        status=1
    fi
    return "$status"
}

dbms_test_project_sources() {
    DBMS_PROJECT_SOURCES=()
    local source
    for source in "${DBMS_MANIFEST_SOURCES[@]}"; do
        [[ "$source" == "src/main.cpp" ]] || DBMS_PROJECT_SOURCES+=("$source")
    done
    DBMS_PROJECT_SOURCES+=("$DBMS_TLS_SOURCE")
}

# Drivers that include main.cpp supply the program entry point themselves.
# Validate the production build before selecting the remaining objects.
dbms_frontend_objects() {
    local source object signature expected
    local -A seen=()
    DBMS_FRONTEND_OBJECTS=()
    signature=$(dbms_main_compile_signature) || return 1
    for source in "${DBMS_MAIN_SOURCES[@]}"; do
        if [[ -n "${seen[$source]:-}" ]]; then
            echo "[frontend] Duplicate production source: $source" >&2
            return 1
        fi
        seen[$source]=1
        object="$DBMS_SOURCE_DIR/build/main_obj/$source.o"
        expected=$(dbms_main_object_signature "$source" "$signature") || return 1
        if [[ ! -f "$object" || ! -f "$object.sha256" || "$(<"$object.sha256")" != "$expected" ]]; then
            echo "[frontend] Missing or stale production object: $object" >&2
            return 1
        fi
        [[ "$source" == src/main.cpp ]] || DBMS_FRONTEND_OBJECTS+=("$object")
    done
    if [[ -z "${seen[src/main.cpp]:-}" || ${#DBMS_FRONTEND_OBJECTS[@]} == 0 ]]; then
        echo "[frontend] Incomplete production source list" >&2
        return 1
    fi
}

dbms_print_tls_status() {
    local prefix="${1:-build}"
    echo "[${prefix}] ${DBMS_TLS_STATUS}"
    echo "[${prefix}] ${DBMS_ZLIB_STATUS}"
}

dbms_newest_header() {
    local newest=""
    local header
    while IFS= read -r header; do
        if [[ -z "$newest" || "$header" -nt "$newest" ]]; then
            newest="$header"
        fi
    done < <(find "${DBMS_SOURCE_DIR}/src" -type f \( -name '*.h' -o -name '*.hpp' -o -name '*.inc' \) -print)
    printf '%s' "$newest"
}

# Optional native-test linker arguments are literal words, never shell code.
# Fault probes can wrap only their own executable's syscalls without changing
# production flags or adding test hooks to the database implementation.
dbms_test_link_flags() {
    DBMS_TEST_EXTRA_LDFLAGS=()
    local line count=0
    while IFS= read -r line && (( count++ < 5 )); do
        if [[ "$line" == '// test_link_flags: '* ]]; then
            IFS=$' \t' read -r -a DBMS_TEST_EXTRA_LDFLAGS <<< "${line#'// test_link_flags: '}"
            return 0
        fi
    done < "$1"
    return 0
}

dbms_cache_signature() {
    {
        printf '%s\n' "${DBMS_CXXFLAGS[@]}"
        printf '%s\n' "${DBMS_PRODUCTION_INCLUDES[@]}"
        printf '%s\n' "${DBMS_TEST_INCLUDES[@]}"
        printf '%s\n' "${DBMS_LDFLAGS[@]}"
        printf '%s\n' "$DBMS_TLS_SOURCE"
        printf '%s\n' "$DBMS_HAS_ZLIB"
        printf 'manifest\n'
        sha256sum -- "$DBMS_MANIFEST"

        # Timestamps are not a safe cache validity boundary: a Git checkout,
        # restore, or copied workspace can leave an older source with a newer
        # mtime than the object file. Include the actual production inputs so
        # stale objects can never be reused after source content changes.
        local source header
        for source in "${DBMS_MANIFEST_SOURCES[@]}" "$DBMS_TLS_SOURCE"; do
            printf 'source %s\n' "$source"
            sha256sum -- "${DBMS_SOURCE_DIR}/${source}"
        done
        while IFS= read -r header; do
            printf 'header %s\n' "${header#"${DBMS_SOURCE_DIR}/"}"
            sha256sum -- "$header"
        done < <(find "${DBMS_SOURCE_DIR}/src" -type f \( -name '*.h' -o -name '*.hpp' -o -name '*.inc' \) -print | sort)
    } | sha256sum | awk '{print $1}'
}

dbms_cache_needs_rebuild() {
    local cache_dir="${1:?cache directory is required}"
    local marker="${cache_dir}/.build-config.sha256"
    [[ ! -f "$marker" || "$(<"$marker")" != "$(dbms_cache_signature)" ]]
}

dbms_write_cache_signature() {
    local cache_dir="${1:?cache directory is required}"
    mkdir -p "$cache_dir"
    printf '%s\n' "$(dbms_cache_signature)" > "${cache_dir}/.build-config.sha256"
}
