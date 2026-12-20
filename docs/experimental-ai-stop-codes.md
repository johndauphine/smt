# Experimental migration stop codes

Read the verdict, `Stop`, stage, attempt issues and per-gap reasons together.
Only `verified_for_suite` establishes success, within the reported scope.
The same code may appear on an earlier failed attempt before automatic
recovery. Keep those attempts. For qualification, start a new complete
batch after a fix. Never edit a candidate or select a response by hand.
See the [operator guide](experimental-ai-migration.md) for setup and recovery.

## Provider failures

Prefix each suffix with `test_author_` or `translator_`. For example,
`test_author_billing` identifies the test author's account. The report
uses fixed codes. A generic `translator_failed` attempt can accompany a
more specific final stop. Provider error messages can contain private material.

| Suffix | Meaning and action |
|---|---|
| `billing` | Insufficient credit or quota. Check the provider account and project limits. |
| `model_access` | The model is missing or unavailable to this account. Check its identifier, endpoint and entitlement. |
| `context_length` | The request exceeds the context window. Check the model and schema size before another batch. |
| `credential` | Authentication or authorization failed. Check the configured credential reference and account. |
| `rate_limited` | Request or token rate exceeded. Wait for capacity and check limits. |
| `policy` | Route, settings or request refused. Check endpoint restrictions, consent and provider support. |
| `unavailable`, `failed` | Transport, service or caller error. Check connectivity and the role's call record. |
| `cancelled`, `timeout` | Request cancelled or timed out. Check cancellation and the configured per-call timeout. |
| `truncated` | Output was cut short. Check the reply size and output token budget. |
| `refused` | The provider declined generation. Inspect the permitted task and provider configuration. |
| `invalid_reply` | Response envelope or completion status was invalid. Check transport and API compatibility. |

## Request, source and trust

| Code | Meaning and action |
|---|---|
| `invalid_request_or_dependencies`, `invalid_verification_candidate`, `unknown_ddl_policy` | Required inputs, limits, author, operation scope or policy are invalid. Check the request and dependencies. |
| `route_or_scratch_preflight_failed`, `model_route_disagrees_with_preflight` | Routes, consent or lab identities cannot be confirmed. Check pinned routes, trust and selected roles. |
| `native_scratch_requires_attested_protection`, `native_scratch_requires_verified_run_attestation` | Native execution lacks independent protection or per-run attestation. Recheck the administrator manifest and live identities. |
| `source_protection_unverified`, `source_omitted_from_protection_inventory` | Source separation is unproven. Verify the protected inventory, identity and address. |
| `catalog_unavailable`, `catalog_recheck_failed`, `source_catalog_changed`, `invalid_catalog` | The metadata read failed, changed, or returned inconsistent facts. Check visibility and stability before a fresh run. |
| `catalog_not_safe_for_model_disclosure` | Source facts cannot be safely disclosed. Review metadata and the permitted schema scope locally. |
| `catalog_capability_gap`, `catalog_outside_hybrid_scope` | Unsupported source facts. Use the catalog findings below. Changing the translator cannot resolve these preflight stops. |
| `source_name_binding_invalid`, `target_name_binding_invalid` | Names collide or cannot be bound. Check target folding, naming rules and object references. |
| `target_compiler_engine_mismatch`, `target_compiler_version_unverified`, `draft_target_version_unsupported` | The target dialect or version does not match a supported profile. Check the actual engine and pinned version. |
| `typed_catalog_target_adapter_unavailable`, `routine_execution_capability_unavailable` | The target lacks a required typed or routine capability. For connected writes, check that every primary key can be bound on both engines. See the [shared write limits](experimental-ai-feature-matrix.md#shared-write-domain). |
| `source_ddl_refused`, `source_ddl_rejected` | Input SQL failed validation or scratch execution. Check the supported source-file syntax and source version. |
| `ddl_input_requires_native_source_rehearsal`, `source_ddl_cleanup_unconfirmed` | Use native source scratch. If cleanup is uncertain, retain the lease and arrange administrator inspection. |
| `hybrid_requires_rehearsal`, `hybrid_source_ddl_unavailable` | Hybrid needs live metadata and rehearsal. Select `--generation ai` for a draft or file input. |
| `hybrid_forbids_target_overrides`, `verify_forbids_translator_route` | Remove supplied target-name overrides in hybrid or the translator route in deterministic verification. |
| `hybrid_program_requires_native_scratch`, `deterministic_program_requires_native_scratch` | Use the attested native program runner. Injected SQL executors cannot run these programs. |
| `deterministic_program_refused`, `hybrid_render_failed`, `hybrid_composition_failed` | Rendering, names, program shape or fill provenance could not be established. Inspect the schema and renderer version. Preserve evidence for diagnosis. |

### Catalog findings

A column may have several findings. Some default expressions can be
deferred to a hybrid gap after the rest of the catalog passes admission.

| Code | Meaning and action |
|---|---|
| `type_or_collation_outside_compiler_scope`, `text_encoding_unverified`, `text_predicate_outside_neutral_scope`, `text_check_collation_unsupported` | Check supported type, encoding, collation and predicate semantics in the [feature matrix](experimental-ai-feature-matrix.md). |
| `default_expression_outside_numeric_scope`, `typed_default_or_identity_requires_adapter`, `typed_default_requires_hybrid` | Check default and identity semantics, type and generation mode. Only admitted sites can become gaps. |
| `identity_definition_incomplete`, `numeric_metadata_incomplete`, `column_metadata_incomplete` | Verify visibility of the full identity or column definition, including precision and scale. |
| `check_definition_missing`, `key_columns_missing`, `object_column_binding_missing` | Missing expression, key or column binding. Inspect metadata visibility and dependencies. |
| `foreign_key_enforcement_disabled`, `foreign_dependency_or_action_unverified` | Check enforcement, parent keys, reference scope and cascade actions. |
| `computed_expression_requires_adapter`, `filtered_index_requires_adapter`, `column_features_require_adapter`, `index_features_require_adapter` | The expression, column or index needs an additional adapter. Keep the original schema for diagnosis. |
| `constraint_or_index_state_requires_adapter`, `constraint_replication_requires_adapter`, `identity_replication_requires_adapter` | Check enforcement, trust, index state or replication semantics. |
| `unsupported_catalog_object`, `non_plain_table`, `inheritance_requires_adapter`, `security_policy_requires_adapter`, `trigger_requires_adapter` | The object or table behavior is outside the supported scope. Do not silently omit it. |

## Test proposal and source reference

SMT may request a repair before freezing. Check `TestRepairs` and
`DiscardedSuites`. Changing the frozen suite invalidates the result.

| Code | Meaning and action |
|---|---|
| `proposal_size_or_encoding`, `invalid_json`, `expected_object`, `unknown_field` | Check response size, JSON encoding and the provider's structured-output support. |
| `case_count`, `case_count_or_shape`, `case_shape`, `action_shape`, `invalid_case` | The response has invalid counts or shape. Check the proposal contract and model. |
| `invalid_case_id`, `repeated_case_id`, `duplicate_actions` | Case names or actions are invalid or repeated. Duplicates cannot increase coverage. Check the reported exclusions. |
| `expected_values_object`, `expected_field_array`, `invalid_column_value_pair`, `duplicate_column` | The values or predicate representation is invalid. Check the selected protocol and column list. |
| `tagged_value_shape`, `binding_shape`, `reference_shape`, `unsupported_value` | A typed value, binding or reference cannot be decoded. Check column types and earlier setup steps. |
| `invalid_action_or_scope`, `case_compilation_failed` | Check operations, identifiers, writable columns and predicates against the source catalog and declared scope. |
| `holdout_case_count`, `invalid_or_overlapping_holdout`, `holdout_compilation_failed` | Check independent holdout size, validity, compilation and separation from the scored suite. |
| `outside_shared_write_domain` | A connected write exceeds the [shared write domain](experimental-ai-feature-matrix.md#shared-write-domain). Check identity, time precision, range and document inputs. |
| `explicit_clock_change_required` | Supply distinct fixed timestamps on insert and positive update for the named column. This includes automatic MySQL update clocks in the shared write domain. |
| `shared_mutation_requires_connected_case` | Keep updates and deletes in the connected scenario. Independent rejection cases in the shared write domain may only insert. |
| `outside_shared_insert_domain` | A proposed write falls outside the [shared insert domain](experimental-ai-feature-matrix.md#shared-insert-domain). Inspect the reported table, column and step for an explicit identity, an unsupported timestamp, a document or an array reference. SMT can request a replacement before freezing. |
| `missing_direct_positive_write`, `missing_required_column_in_setup`, `null_in_nonnullable_setup`, `generated_identity_in_setup` | The suite cannot demonstrate the requested writes. Check mandatory setup values, generated identities and operation coverage. |
| `expected_one_insert_per_table`, `expected_one_unique_case_per_table`, `too_many_rejection_cases` | Check the connected suite's cases, dependency inserts and rejection budget. |
| `expected_insert_update_optional_null_probe_delete`, `expected_single_table_insert_update_optional_null_probe_delete`, `expected_one_required_null_probe` | The required operation sequence or null probe is missing. Check declared scope and the connected scenario contract. |
| `predicate_requires_all_primary_key_references`, `reference_own_inserted_primary_key` | Check that each action references every key of its own earlier insert. |
| `change_writable_non_key_column`, `update_outside_listed_columns`, `update_repeats_inserted_values` | The update must change a listed writable non-key value. Check column eligibility and values. |
| `email_control_setup_missing`, `email_control_outside_scope` | A checked address needs a positive insert and a bounded setup for independent invalid writes. Inspect the proposed value, its width, parent references and control count. |
| `email_control_unconfirmed` | Inspect the positive insert and both source observations. Every malformed address must be rejected by the expected named check. |
| `connected_source_step_failed`, `source_setup_rejected` | A connected step or its setup failed on the source. Inspect the failed position and source constraints. |
| `source_direct_write_unconfirmed`, `source_insert_unconfirmed`, `source_update_unconfirmed`, `source_delete_unconfirmed`, `source_update_unchanged`, `source_null_probe_unconfirmed` | Source evidence does not prove the requested effect. Inspect row counts, state and rejection attribution. |
| `source_observation_incomplete`, `source_observations_disagree`, `prefix_observations_disagree` | Independent observations are incomplete or inconsistent. Check reproducibility, session settings and generated values. |

## Candidate and scratch execution

| Code | Meaning and action |
|---|---|
| `script_size_or_encoding`, `empty_or_oversized_script`, `script_refused` | The script is incomplete, oversized or outside policy. Check dialect, limits and refusal stage. |
| `fragment_reply_invalid`, `fragment_refused` | Fragment IDs or syntax failed. Inspect the requested gap set and refusal codes below. |
| `scratch_unavailable`, `validation_unavailable`, `scratch_observation_failed` | Check leases, attested sessions, catalog access and lab health. Confirm cleanup before reuse. |
| `scratch_cleanup_unconfirmed` | Stop using the slot. Retain lease records and have the administrator reconcile identities and remaining objects. |
| `missing_build_evidence`, `missing_catalog_fingerprint`, `scratch_catalog_changed` | Scratch state is unproven or changed. Preserve evidence and check build readback and isolation. |
| `source_copy_not_faithful` | Source scratch differs from the source. Check catalog and session semantics before investigating the target. |
| `build_rejected`, `target_build_rejected`, `target_catalog_differs` | Inspect build stage, statement number, rejection code and target catalog differences. |
| `missing_or_extra_steps`, `missing_step_or_affected_count`, `missing_final_step`, `unknown_step_outcome` | Step count, outcome or affected row count is incomplete. Check the observation adapter and action order. |
| `write_effect_unconfirmed`, `inserted_row_unconfirmed`, `table_observation_incomplete`, `unclassified_observable_effect` | Row identity or resulting state cannot be established. Check keys and complete state capture. |
| `rejection_unconfirmed`, `rejection_mismatch` | Verify the rejected step, reason, logical object and unchanged resulting data on both sides. |
| `invalid_write_admitted`, `lost_valid_write`, `effect_mismatch` | Acceptance or state differs from the source. Inspect the first differing step and automatic correction history. |

### Fragment refusals

| Code | Meaning and action |
|---|---|
| `fragment_context`, `fragment_column_unknown` | Check gap kind, dialect and permitted columns. |
| `fragment_empty`, `fragment_too_long`, `fragment_encoding`, `fragment_limit` | Check encoding, length and grammar resource bounds. |
| `fragment_character`, `fragment_comment`, `fragment_separator` | Forbidden characters, comments or statement boundaries. Only one expression is allowed. |
| `fragment_literal`, `fragment_number`, `fragment_identifier` | Check literal, numeric or identifier syntax. |
| `fragment_function_refused`, `fragment_type_refused`, `fragment_syntax`, `fragment_shape` | The expression is outside the approved grammar. Inspect the refusal for that gap. |

## Gap verification

| Code | Meaning and action |
|---|---|
| `gap_coverage_not_planned`, `gap_coverage_unconfirmed` | Check whether a proposed and then observed case can drive the gap. |
| `gap_not_exercised`, `gap_tests_insensitive` | No confirmed exercise or no evidence that absence would matter. Inspect omissions, accepted writes and attributed rejections. |
| `gap_not_rehearsed`, `gap_not_judged` | Comparison or gap evaluation was never reached. Check the earlier stop. |
| `gap_behaviour_differs` | A case driving the gap disagreed with the source. Inspect the attempt and permitted feedback. |
| `gap_repair_failed`, `gap_repair_not_better` | The replacement failed or left at least as many gaps uncovered. Inspect the retained suite and discarded proposal. |

## Completion, evidence and replay

| Code | Meaning and action |
|---|---|
| `suite_matched`, `rehearsal_not_run`, `candidate_not_verified` | The comparison matched, was skipped or failed. Check the final verdict, operation scope, gaps and holdouts. A draft cannot verify behavior. |
| `budget_exhausted`, `repeated_script`, `no_correctable_evidence` | The attempt limit was reached, a script recurred or no safe corrective evidence remained. Inspect all attempts before planning a fresh batch. |
| `holdout_differences`, `holdout_evidence_incomplete` | Independent cases differ or lack evidence. Inspect holdout results separately from the scored suite. |
| `context_cancelled`, `artifact_save_failed` | Interruption or failed persistence. Check cleanup, private directory permissions and available storage. |
| `invalid_replay_request`, `bundle_digest_or_version_invalid`, `bundle_evidence_invalid`, `bundle_digest_version_or_evidence_invalid` | Check the original bundle, trusted digest, evidence completeness and compatible version. Never replace a digest to force replay. |
| `renderer_version_changed`, `deterministic_program_changed`, `hybrid_program_changed` | The renderer or reconstructed bytes changed. Replay with the original compatible executable or qualify a fresh run. |
| `native_replay_requires_verified_run_attestation`, `scratch_replay_attestation_required`, `scratch_replay_requires_fresh_leases`, `replay_protection_inventory_changed` | Restore the trusted protection inventory and attest fresh leases before replay. |
| `source_observations_changed`, `target_observations_changed`, `holdout_source_observations_changed`, `holdout_target_observations_changed` | Observations diverged during replay. Compare catalog, versions, lab settings and step evidence. |
| `replay` | A replay was performed. Read the replay verdict and evidence for its result. |
