# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import TypeVar

import attr
from openlineage.client import event_v2
from openlineage.client.facet_v2 import column_lineage_dataset, lineage

_LINEAGE_FACET = "lineage"
_COLUMN_LINEAGE_FACET = "columnLineage"

_EventT = TypeVar("_EventT")
_DatasetId = tuple[str, str]
_TransformationKey = tuple[str, str | None, str | None, bool | None]
_InputFieldKey = tuple[str, str, str, tuple[_TransformationKey, ...]]
_LineageDatasetInputKey = tuple[str, str, str | None, tuple[_TransformationKey, ...]]


class LineageCompatibility(Enum):
    """Controls translation between explicit lineage facets and legacy lineage fields."""

    NONE = "none"
    LEGACY = "legacy"
    MODERN = "modern"
    BOTH = "both"

    @classmethod
    def from_value(cls, value: LineageCompatibility | str | None) -> LineageCompatibility:
        if value is None:
            return cls.NONE
        if isinstance(value, cls):
            return value
        if isinstance(value, str):
            normalized = value.strip().lower()
            if not normalized:
                return cls.NONE
            try:
                return cls(normalized)
            except ValueError as err:
                allowed = ", ".join(mode.value for mode in cls)
                msg = f"Unsupported lineage compatibility mode: {value!r}. Expected one of: {allowed}."
                raise ValueError(msg) from err
        allowed = ", ".join(mode.value for mode in cls)
        msg = (
            f"Unsupported lineage compatibility mode: {value!r} ({type(value).__name__}). "
            f"Expected one of: {allowed}."
        )
        raise ValueError(msg)


def _parse_lineage_compatibility(value: LineageCompatibility | str | None) -> LineageCompatibility:
    return LineageCompatibility.from_value(value)


@attr.define
class LineageConfig:
    """Configuration for lineage compatibility translation."""

    compatibility: LineageCompatibility = attr.field(
        default=LineageCompatibility.NONE,
        converter=_parse_lineage_compatibility,
    )


@dataclass(frozen=True)
class _LineageFacetState:
    present: bool
    active_facet: lineage.LineageJobFacet | None


@dataclass
class _GeneratedColumnLineage:
    dataset: dict[_InputFieldKey, column_lineage_dataset.InputField] = field(default_factory=dict)
    fields: dict[str, dict[_InputFieldKey, column_lineage_dataset.InputField]] = field(default_factory=dict)


@dataclass
class _ModernEntryAccumulator:
    target: _DatasetId
    inputs: dict[_LineageDatasetInputKey, lineage.LineageDatasetInput] = field(default_factory=dict)
    fields: dict[str, dict[_LineageDatasetInputKey, lineage.LineageDatasetInput]] = field(
        default_factory=dict
    )

    def build(self) -> lineage.LineageDatasetEntry:
        entry_inputs: list[lineage.LineageInput] | None = list(self.inputs.values()) if self.inputs else None
        entry_fields: dict[str, lineage.LineageFieldEntry] | None = (
            {
                field_name: lineage.LineageFieldEntry(inputs=list(field_inputs.values()))
                for field_name, field_inputs in self.fields.items()
            }
            if self.fields
            else None
        )
        return lineage.LineageDatasetEntry(
            namespace=self.target[0],
            name=self.target[1],
            type="DATASET",
            inputs=entry_inputs,
            fields=entry_fields,
        )


@dataclass(frozen=True)
class _TranslatedParts:
    job: event_v2.Job
    inputs: list[event_v2.InputDataset] | None
    outputs: list[event_v2.OutputDataset] | None


class LineageCompatibilityConverter:
    """Translates between explicit lineage facets and legacy inputs, outputs and column lineage."""

    @classmethod
    def convert(
        cls,
        event: _EventT,
        compatibility: LineageCompatibility | str | None,
    ) -> _EventT:
        mode = LineageCompatibility.from_value(compatibility)
        if mode == LineageCompatibility.NONE:
            return event
        if not isinstance(event, (event_v2.RunEvent, event_v2.JobEvent)):
            return event

        event_run_id = event.run.runId if isinstance(event, event_v2.RunEvent) and event.run else None
        translated = cls._translate(
            event_producer=event.producer,
            event_run_id=event_run_id,
            job=event.job,
            inputs=event.inputs,
            outputs=event.outputs,
            compatibility=mode,
        )
        if translated is None:
            return event

        updated = attr.evolve(
            event,
            job=translated.job,
            inputs=translated.inputs,
            outputs=translated.outputs,
        )
        if updated.schemaURL != event.schemaURL:
            updated.schemaURL = event.schemaURL
        return updated

    @classmethod
    def _translate(
        cls,
        *,
        event_producer: str,
        event_run_id: str | None,
        job: event_v2.Job | None,
        inputs: list[event_v2.InputDataset] | None,
        outputs: list[event_v2.OutputDataset] | None,
        compatibility: LineageCompatibility,
    ) -> _TranslatedParts | None:
        if job is None:
            return None

        state = _inspect_lineage_facet(job)
        if compatibility == LineageCompatibility.LEGACY:
            if state.active_facet is None:
                return None
            return cls._add_legacy_lineage(
                event_producer, event_run_id, job, inputs, outputs, state.active_facet
            )
        if compatibility == LineageCompatibility.MODERN:
            if state.present:
                return None
            return cls._add_modern_lineage(
                event_producer,
                job,
                inputs,
                outputs,
                backfill_missing_event_inputs=False,
            )
        if compatibility == LineageCompatibility.BOTH:
            if state.present:
                if state.active_facet is None:
                    return None
                return cls._add_legacy_lineage(
                    event_producer, event_run_id, job, inputs, outputs, state.active_facet
                )
            return cls._add_modern_lineage(
                event_producer,
                job,
                inputs,
                outputs,
                backfill_missing_event_inputs=True,
            )
        return None

    @classmethod
    def _add_legacy_lineage(
        cls,
        event_producer: str,
        event_run_id: str | None,
        job: event_v2.Job,
        existing_inputs: list[event_v2.InputDataset] | None,
        existing_outputs: list[event_v2.OutputDataset] | None,
        lineage_facet: lineage.LineageJobFacet,
    ) -> _TranslatedParts | None:
        entries = lineage_facet.entries
        if not entries:
            return None

        facet_producer = lineage_facet._producer or event_producer

        known_inputs: set[_DatasetId] = set()
        if existing_inputs:
            for inp in existing_inputs:
                dataset_id = _dataset_id_from(inp)
                if dataset_id is not None:
                    known_inputs.add(dataset_id)

        working_outputs: list[event_v2.OutputDataset] = list(existing_outputs or [])
        output_indices_by_target: dict[_DatasetId, list[int]] = {}
        for idx, output in enumerate(working_outputs):
            dataset_id = _dataset_id_from(output)
            if dataset_id is not None:
                output_indices_by_target.setdefault(dataset_id, []).append(idx)

        added_inputs: list[event_v2.InputDataset] = []
        outputs_changed = False
        generated_cll: dict[_DatasetId, _GeneratedColumnLineage] = {}

        for entry in entries:
            if isinstance(entry, lineage.LineageDatasetEntry):
                # Skip cross-job dataset entries whose only sources are LineageJobInputs
                # targeting another job/run; otherwise legacy consumers would treat this
                # job as the writer of a dataset produced by another job.
                if _is_foreign_job_only_dataset_entry(entry, job, event_run_id):
                    continue
                target = _dataset_id_from(entry)
                if target is not None and target not in output_indices_by_target:
                    new_output = event_v2.OutputDataset(namespace=target[0], name=target[1])
                    new_idx = len(working_outputs)
                    working_outputs.append(new_output)
                    output_indices_by_target.setdefault(target, []).append(new_idx)
                    outputs_changed = True

                _collect_legacy_inputs_and_dataset_lineage(
                    entry.inputs,
                    target,
                    known_inputs,
                    added_inputs,
                    generated_cll,
                )
                if target is not None:
                    _collect_legacy_field_lineage(
                        entry.fields,
                        target,
                        known_inputs,
                        added_inputs,
                        generated_cll,
                    )
            elif isinstance(entry, lineage.LineageJobEntry) and _is_own_job_entry(entry, job, event_run_id):
                _collect_legacy_inputs_and_dataset_lineage(
                    entry.inputs,
                    None,
                    known_inputs,
                    added_inputs,
                    generated_cll,
                )

        for target, generated in generated_cll.items():
            target_indices = output_indices_by_target.get(target)
            if target_indices:
                if _merge_column_lineage(working_outputs, target_indices, generated, facet_producer):
                    outputs_changed = True

        if not added_inputs and not outputs_changed:
            return None

        final_inputs: list[event_v2.InputDataset] | None
        if not added_inputs:
            final_inputs = existing_inputs
        else:
            final_inputs = [*(existing_inputs or []), *added_inputs]

        final_outputs = working_outputs if outputs_changed else existing_outputs
        return _TranslatedParts(job=job, inputs=final_inputs, outputs=final_outputs)

    @classmethod
    def _add_modern_lineage(
        cls,
        event_producer: str,
        job: event_v2.Job,
        existing_inputs: list[event_v2.InputDataset] | None,
        existing_outputs: list[event_v2.OutputDataset] | None,
        *,
        backfill_missing_event_inputs: bool,
    ) -> _TranslatedParts | None:
        if not existing_outputs:
            return None

        known_event_inputs: set[_DatasetId] = set()
        common_inputs: dict[_LineageDatasetInputKey, lineage.LineageDatasetInput] = {}
        if existing_inputs:
            for inp in existing_inputs:
                input_id = _dataset_id_from(inp)
                if input_id is not None:
                    known_event_inputs.add(input_id)
                    dataset_input = lineage.LineageDatasetInput(
                        namespace=input_id[0],
                        name=input_id[1],
                        type="DATASET",
                        transformations=None,
                    )
                    common_inputs.setdefault(_lineage_input_key(dataset_input), dataset_input)

        unique_targets: set[_DatasetId] = set()
        targets_with_cll: set[_DatasetId] = set()
        for output in existing_outputs:
            target = _dataset_id_from(output)
            if target is None:
                continue
            unique_targets.add(target)
            if _has_usable_column_lineage_data(_get_active_column_lineage(output)):
                targets_with_cll.add(target)

        single_output = len(unique_targets) == 1

        entries_by_target: dict[_DatasetId, _ModernEntryAccumulator] = {}
        referenced_column_inputs: dict[_DatasetId, None] = {}
        for output in existing_outputs:
            target = _dataset_id_from(output)
            if target is None:
                continue
            accumulator = entries_by_target.get(target)
            if accumulator is None:
                accumulator = _ModernEntryAccumulator(target=target)
                entries_by_target[target] = accumulator

            has_cll = target in targets_with_cll
            if not has_cll or (single_output and common_inputs):
                for key, item in common_inputs.items():
                    accumulator.inputs.setdefault(key, item)

            cll = _get_active_column_lineage(output)
            if cll is not None:
                _add_modern_column_lineage(accumulator, cll, referenced_column_inputs)

        if not entries_by_target:
            return None

        entries: list[lineage.LineageEntry] = [acc.build() for acc in entries_by_target.values()]
        lineage_facet = lineage.LineageJobFacet(entries=entries, producer=event_producer)
        updated_job_facets = dict(job.facets or {})
        updated_job_facets[_LINEAGE_FACET] = lineage_facet
        updated_job = attr.evolve(job, facets=updated_job_facets)

        final_inputs = existing_inputs
        if backfill_missing_event_inputs and referenced_column_inputs:
            added_inputs: list[event_v2.InputDataset] = []
            for referenced in referenced_column_inputs:
                _add_legacy_input(referenced, known_event_inputs, added_inputs)
            if added_inputs:
                final_inputs = [*(existing_inputs or []), *added_inputs]

        return _TranslatedParts(job=updated_job, inputs=final_inputs, outputs=existing_outputs)


def _inspect_lineage_facet(job: event_v2.Job) -> _LineageFacetState:
    if not job.facets or _LINEAGE_FACET not in job.facets:
        return _LineageFacetState(present=False, active_facet=None)
    raw = job.facets[_LINEAGE_FACET]
    if raw is None:
        return _LineageFacetState(present=False, active_facet=None)
    if getattr(raw, "_deleted", None) is True or not isinstance(raw, lineage.LineageJobFacet):
        return _LineageFacetState(present=True, active_facet=None)
    return _LineageFacetState(present=True, active_facet=raw)


def _is_own_job_ref(
    namespace: str | None,
    name: str | None,
    run_id: str | None,
    event_job: event_v2.Job,
    event_run_id: str | None,
) -> bool:
    if run_id is not None and run_id != event_run_id:
        return False
    if namespace is None and name is None:
        return True
    return namespace == event_job.namespace and name == event_job.name


def _is_own_job_entry(
    entry: lineage.LineageJobEntry,
    event_job: event_v2.Job,
    event_run_id: str | None,
) -> bool:
    return _is_own_job_ref(entry.namespace, entry.name, entry.runId, event_job, event_run_id)


def _is_foreign_job_only_dataset_entry(
    entry: lineage.LineageDatasetEntry,
    event_job: event_v2.Job,
    event_run_id: str | None,
) -> bool:
    has_any_input = False
    all_inputs: list[lineage.LineageInput] = list(entry.inputs or [])
    if entry.fields:
        for field_entry in entry.fields.values():
            if isinstance(field_entry, lineage.LineageFieldEntry) and field_entry.inputs:
                all_inputs.extend(field_entry.inputs)

    for inp in all_inputs:
        if inp is None:
            continue
        has_any_input = True
        if not isinstance(inp, lineage.LineageJobInput):
            return False
        if _is_own_job_ref(inp.namespace, inp.name, inp.runId, event_job, event_run_id):
            return False
    return has_any_input


def _dataset_id_from(obj: object) -> _DatasetId | None:
    if obj is None:
        return None
    namespace = getattr(obj, "namespace", None)
    name = getattr(obj, "name", None)
    if not isinstance(namespace, str) or not isinstance(name, str):
        return None
    return (namespace, name)


def _cll_input_field_id(obj: object) -> _DatasetId | None:
    if not isinstance(obj, column_lineage_dataset.InputField):
        return None
    if not isinstance(obj.namespace, str) or not isinstance(obj.name, str) or not isinstance(obj.field, str):
        return None
    return (obj.namespace, obj.name)


def _add_legacy_input(
    dataset_id: _DatasetId,
    known_inputs: set[_DatasetId],
    added_inputs: list[event_v2.InputDataset],
) -> None:
    if dataset_id not in known_inputs:
        known_inputs.add(dataset_id)
        added_inputs.append(event_v2.InputDataset(namespace=dataset_id[0], name=dataset_id[1]))


def _collect_legacy_inputs_and_dataset_lineage(
    lineage_inputs: list[lineage.LineageInput] | None,
    target: _DatasetId | None,
    known_inputs: set[_DatasetId],
    added_inputs: list[event_v2.InputDataset],
    generated_cll: dict[_DatasetId, _GeneratedColumnLineage],
) -> None:
    if not lineage_inputs:
        return
    for inp in lineage_inputs:
        if not isinstance(inp, lineage.LineageDatasetInput):
            continue
        input_id = _dataset_id_from(inp)
        if input_id is None:
            continue
        _add_legacy_input(input_id, known_inputs, added_inputs)
        if target is not None and inp.field is not None:
            legacy_field = _to_legacy_input_field(inp)
            generated = generated_cll.setdefault(target, _GeneratedColumnLineage())
            generated.dataset.setdefault(_input_field_key(legacy_field), legacy_field)


def _collect_legacy_field_lineage(
    fields: dict[str, lineage.LineageFieldEntry] | None,
    target: _DatasetId,
    known_inputs: set[_DatasetId],
    added_inputs: list[event_v2.InputDataset],
    generated_cll: dict[_DatasetId, _GeneratedColumnLineage],
) -> None:
    if not fields:
        return
    for field_name, field_entry in fields.items():
        if field_entry is None or field_entry.inputs is None:
            continue
        if len(field_entry.inputs) == 0:
            generated = generated_cll.setdefault(target, _GeneratedColumnLineage())
            generated.fields.setdefault(field_name, {})
            continue
        for inp in field_entry.inputs:
            if not isinstance(inp, lineage.LineageDatasetInput):
                continue
            input_id = _dataset_id_from(inp)
            if input_id is None:
                continue
            _add_legacy_input(input_id, known_inputs, added_inputs)
            if inp.field is not None:
                legacy_field = _to_legacy_input_field(inp)
                generated = generated_cll.setdefault(target, _GeneratedColumnLineage())
                field_map = generated.fields.setdefault(field_name, {})
                field_map.setdefault(_input_field_key(legacy_field), legacy_field)


def _to_legacy_input_field(inp: lineage.LineageDatasetInput) -> column_lineage_dataset.InputField:
    transformations: list[column_lineage_dataset.Transformation] | None = None
    if inp.transformations:
        converted = [
            column_lineage_dataset.Transformation(
                type=t.type,
                subtype=t.subtype,
                description=t.description,
                masking=t.masking,
            )
            for t in inp.transformations
            if t is not None
        ]
        if converted:
            transformations = converted
    return column_lineage_dataset.InputField(
        namespace=inp.namespace,
        name=inp.name,
        field=inp.field or "",
        transformations=transformations,
    )


def _to_modern_input_field(inp: column_lineage_dataset.InputField) -> lineage.LineageDatasetInput:
    transformations: list[lineage.LineageTransformation] | None = None
    if inp.transformations:
        converted = [
            lineage.LineageTransformation(
                type=t.type,
                subtype=t.subtype,
                description=t.description,
                masking=t.masking,
            )
            for t in inp.transformations
            if t is not None
        ]
        if converted:
            transformations = converted
    return lineage.LineageDatasetInput(
        namespace=inp.namespace,
        name=inp.name,
        type="DATASET",
        field=inp.field,
        transformations=transformations,
    )


def _add_modern_column_lineage(
    accumulator: _ModernEntryAccumulator,
    cll: column_lineage_dataset.ColumnLineageDatasetFacet,
    referenced_column_inputs: dict[_DatasetId, None],
) -> None:
    if cll.dataset:
        for inp in cll.dataset:
            input_id = _cll_input_field_id(inp)
            if input_id is None:
                continue
            modern_input = _to_modern_input_field(inp)
            accumulator.inputs.setdefault(_lineage_input_key(modern_input), modern_input)
            referenced_column_inputs[input_id] = None

    if not cll.fields:
        return
    for field_name, field_value in cll.fields.items():
        if not isinstance(field_value, column_lineage_dataset.Fields) or field_value.inputFields is None:
            continue
        if len(field_value.inputFields) == 0:
            accumulator.fields.setdefault(field_name, {})
            continue
        for inp in field_value.inputFields:
            input_id = _cll_input_field_id(inp)
            if input_id is None:
                continue
            modern_input = _to_modern_input_field(inp)
            field_map = accumulator.fields.setdefault(field_name, {})
            field_map.setdefault(_lineage_input_key(modern_input), modern_input)
            referenced_column_inputs[input_id] = None


def _get_active_column_lineage(
    output: event_v2.OutputDataset,
) -> column_lineage_dataset.ColumnLineageDatasetFacet | None:
    if not output.facets:
        return None
    raw = output.facets.get(_COLUMN_LINEAGE_FACET)
    if raw is None or getattr(raw, "_deleted", None) is True:
        return None
    if isinstance(raw, column_lineage_dataset.ColumnLineageDatasetFacet):
        return raw
    return None


def _has_occupied_column_lineage_slot(output: event_v2.OutputDataset) -> bool:
    if not output.facets:
        return False
    raw = output.facets.get(_COLUMN_LINEAGE_FACET)
    if raw is None:
        return False
    if getattr(raw, "_deleted", None) is True:
        return True
    return not isinstance(raw, column_lineage_dataset.ColumnLineageDatasetFacet)


def _has_usable_column_lineage_data(
    cll: column_lineage_dataset.ColumnLineageDatasetFacet | None,
) -> bool:
    if cll is None:
        return False
    if cll.dataset:
        for inp in cll.dataset:
            if _cll_input_field_id(inp) is not None:
                return True
    if cll.fields:
        for field_value in cll.fields.values():
            if not isinstance(field_value, column_lineage_dataset.Fields) or field_value.inputFields is None:
                continue
            if len(field_value.inputFields) == 0:
                return True
            for inp in field_value.inputFields:
                if _cll_input_field_id(inp) is not None:
                    return True
    return False


def _merge_column_lineage(
    outputs: list[event_v2.OutputDataset],
    target_indices: list[int],
    generated: _GeneratedColumnLineage,
    facet_producer: str,
) -> bool:
    existing_facet_indices: list[int] = []
    first_writable_index: int | None = None
    for idx in target_indices:
        output = outputs[idx]
        if _has_occupied_column_lineage_slot(output):
            continue
        if first_writable_index is None:
            first_writable_index = idx
        if _get_active_column_lineage(output) is not None:
            existing_facet_indices.append(idx)

    if not existing_facet_indices:
        if first_writable_index is None:
            return False
        created = _build_column_lineage_facet(generated, facet_producer)
        outputs[first_writable_index] = _with_column_lineage(outputs[first_writable_index], created)
        return True

    seen_dataset_inputs: set[_InputFieldKey] = set()
    seen_field_inputs: dict[str, set[_InputFieldKey]] = {}
    field_owner_output_index: dict[str, int] = {}
    unwritable_fields: set[str] = set()

    for idx in existing_facet_indices:
        existing = _get_active_column_lineage(outputs[idx])
        if existing is None:
            continue
        if existing.dataset:
            for inp in existing.dataset:
                if isinstance(inp, column_lineage_dataset.InputField):
                    seen_dataset_inputs.add(_input_field_key(inp))
        if existing.fields:
            for field_name, field_value in existing.fields.items():
                if not isinstance(field_value, column_lineage_dataset.Fields):
                    unwritable_fields.add(field_name)
                    continue
                field_owner_output_index.setdefault(field_name, idx)
                seen = seen_field_inputs.setdefault(field_name, set())
                if field_value.inputFields:
                    for inp in field_value.inputFields:
                        if isinstance(inp, column_lineage_dataset.InputField):
                            seen.add(_input_field_key(inp))

    primary_output_idx = existing_facet_indices[0]
    added_dataset_inputs: list[column_lineage_dataset.InputField] = []
    for key, candidate in generated.dataset.items():
        if key not in seen_dataset_inputs:
            seen_dataset_inputs.add(key)
            added_dataset_inputs.append(candidate)

    additions_by_output: dict[int, dict[str, list[column_lineage_dataset.InputField]]] = {}
    for field_name, field_candidates in generated.fields.items():
        owner_idx = field_owner_output_index.get(field_name)
        if owner_idx is None:
            if field_name in unwritable_fields:
                continue
            additions_by_output.setdefault(primary_output_idx, {})[field_name] = list(
                field_candidates.values()
            )
            field_owner_output_index[field_name] = primary_output_idx
            seen = seen_field_inputs.setdefault(field_name, set())
            seen.update(field_candidates.keys())
        else:
            seen = seen_field_inputs.setdefault(field_name, set())
            for key, candidate in field_candidates.items():
                if key not in seen:
                    seen.add(key)
                    additions_by_output.setdefault(owner_idx, {}).setdefault(field_name, []).append(candidate)

    if not added_dataset_inputs and not additions_by_output:
        return False

    outputs_to_update: dict[int, None] = dict.fromkeys(additions_by_output)
    if added_dataset_inputs:
        outputs_to_update[primary_output_idx] = None

    for idx in outputs_to_update:
        original = outputs[idx]
        existing = _get_active_column_lineage(original)
        if existing is None:
            continue
        extra_dataset = added_dataset_inputs if idx == primary_output_idx else []
        extra_fields = additions_by_output.get(idx, {})
        merged = _merge_into_existing_column_lineage(existing, extra_dataset, extra_fields)
        outputs[idx] = _with_column_lineage(original, merged)

    return True


def _build_column_lineage_facet(
    generated: _GeneratedColumnLineage,
    facet_producer: str,
) -> column_lineage_dataset.ColumnLineageDatasetFacet:
    fields = {
        field_name: column_lineage_dataset.Fields(inputFields=list(field_inputs.values()))
        for field_name, field_inputs in generated.fields.items()
    }
    dataset = list(generated.dataset.values()) if generated.dataset else None
    return column_lineage_dataset.ColumnLineageDatasetFacet(
        fields=fields,
        dataset=dataset,
        producer=facet_producer,
    )


def _merge_into_existing_column_lineage(
    existing: column_lineage_dataset.ColumnLineageDatasetFacet,
    extra_dataset: list[column_lineage_dataset.InputField],
    extra_fields: dict[str, list[column_lineage_dataset.InputField]],
) -> column_lineage_dataset.ColumnLineageDatasetFacet:
    merged_fields: dict[str, column_lineage_dataset.Fields] = dict(existing.fields or {})
    for field_name, added in extra_fields.items():
        current_field = merged_fields.get(field_name)
        if current_field is None:
            merged_fields[field_name] = column_lineage_dataset.Fields(inputFields=list(added))
        elif isinstance(current_field, column_lineage_dataset.Fields):
            combined_inputs = [*(current_field.inputFields or []), *added]
            merged_fields[field_name] = attr.evolve(current_field, inputFields=combined_inputs)

    if extra_dataset:
        merged_dataset: list[column_lineage_dataset.InputField] | None = [
            *(existing.dataset or []),
            *extra_dataset,
        ]
    else:
        merged_dataset = existing.dataset

    merged = attr.evolve(existing, fields=merged_fields, dataset=merged_dataset)
    if merged._schemaURL != existing._schemaURL:
        merged._schemaURL = existing._schemaURL
    return merged


def _with_column_lineage(
    output: event_v2.OutputDataset,
    column_lineage: column_lineage_dataset.ColumnLineageDatasetFacet,
) -> event_v2.OutputDataset:
    updated_facets = dict(output.facets or {})
    updated_facets[_COLUMN_LINEAGE_FACET] = column_lineage
    return attr.evolve(output, facets=updated_facets)


def _transformations_key(
    transformations: list[column_lineage_dataset.Transformation] | list[lineage.LineageTransformation] | None,
) -> tuple[_TransformationKey, ...]:
    if not transformations:
        return ()
    return tuple((t.type, t.subtype, t.description, t.masking) for t in transformations if t is not None)


def _input_field_key(inp: column_lineage_dataset.InputField) -> _InputFieldKey:
    return (inp.namespace, inp.name, inp.field, _transformations_key(inp.transformations))


def _lineage_input_key(inp: lineage.LineageDatasetInput) -> _LineageDatasetInputKey:
    return (inp.namespace, inp.name, inp.field, _transformations_key(inp.transformations))
