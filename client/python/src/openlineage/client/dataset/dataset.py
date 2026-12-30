# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import copy
import logging
from typing import Any, Literal

import attr
from openlineage.client.dataset.trimmers import (
    DatasetNameTrimmer,
    DateTrimmer,
    KeyValueTrimmer,
    MultiDirDateTrimmer,
    YearMonthTrimmer,
)
from openlineage.client.event_v2 import Dataset, InputDataset, Job, OutputDataset
from openlineage.client.facet_v2 import base_subset_dataset, column_lineage_dataset, lineage
from openlineage.client.utils import LogDeduplicationFilter, import_from_string

log = logging.getLogger(__name__)
log_once = logging.getLogger(f"{__name__}.log_once")
log_once.addFilter(LogDeduplicationFilter())

BUILTIN_TRIMMERS = (
    KeyValueTrimmer,
    DateTrimmer,
    MultiDirDateTrimmer,
    YearMonthTrimmer,
)


def _lineage_input_key(inp: lineage.LineageInput) -> tuple[Any, ...] | None:
    if type(inp) is lineage.LineageDatasetInput:
        tx: tuple[Any, ...] | None = None
        if inp.transformations is not None:
            tx_items: list[Any] = []
            for t in inp.transformations:
                if type(t) is lineage.LineageTransformation:
                    tx_items.append((t.type, t.subtype, t.description, t.masking))
                elif t is None:
                    tx_items.append(None)
                else:
                    return None
            tx = tuple(tx_items)
        return ("DATASET", inp.namespace, inp.name, inp.field, tx)
    if type(inp) is lineage.LineageJobInput:
        tx = None
        if inp.transformations is not None:
            tx_items = []
            for t in inp.transformations:
                if type(t) is lineage.LineageTransformation:
                    tx_items.append((t.type, t.subtype, t.description, t.masking))
                elif t is None:
                    tx_items.append(None)
                else:
                    return None
            tx = tuple(tx_items)
        return ("JOB", inp.namespace, inp.name, inp.runId, tx)
    return None


class _LineageInputSet:
    """Order-preserving deduplicating list for LineageInput with O(1) lookup for standard inputs."""

    def __init__(self, initial: list[lineage.LineageInput] | None = None) -> None:
        self.items: list[lineage.LineageInput] = []
        self._seen_keys: set[tuple[Any, ...]] = set()
        if initial:
            self.extend(initial)

    def add(self, inp: lineage.LineageInput) -> bool:
        key = _lineage_input_key(inp)
        if key is not None:
            try:
                if key in self._seen_keys:
                    return False
                self._seen_keys.add(key)
                self.items.append(inp)
                return True
            except TypeError:
                pass
        if inp in self.items:
            return False
        self.items.append(inp)
        return True

    def extend(self, inputs: list[lineage.LineageInput]) -> bool:
        added = False
        for inp in inputs:
            if self.add(inp):
                added = True
        return added


class _MergedLineageDatasetEntry:
    """Mutable accumulator for coalescing LineageDatasetEntry records in linear time."""

    def __init__(
        self,
        entry: lineage.LineageDatasetEntry,
        input_kind: Literal["empty", "job_only", "other"],
    ) -> None:
        self.entry = entry
        self.input_kind = input_kind
        self.inputs: _LineageInputSet | None = (
            _LineageInputSet(entry.inputs) if entry.inputs is not None else None
        )
        self.fields: dict[str, tuple[lineage.LineageFieldEntry, _LineageInputSet | None]] | None = None
        if entry.fields is not None:
            self.fields = {
                field_name: (field_entry, None) for field_name, field_entry in entry.fields.items()
            }

    def merge(
        self,
        incoming: lineage.LineageDatasetEntry,
        incoming_kind: Literal["empty", "job_only", "other"],
    ) -> None:
        if incoming_kind == "other" or self.input_kind == "empty":
            self.input_kind = incoming_kind

        if incoming.inputs is not None:
            if self.inputs is None:
                self.inputs = _LineageInputSet(incoming.inputs)
            else:
                self.inputs.extend(incoming.inputs)

        if incoming.fields is not None:
            if self.fields is None:
                self.fields = {}
            for field_name, field_entry in incoming.fields.items():
                existing = self.fields.get(field_name)
                if existing is None:
                    self.fields[field_name] = (field_entry, None)
                    continue
                existing_entry, existing_set = existing
                if not (
                    isinstance(existing_entry, lineage.LineageFieldEntry)
                    and isinstance(field_entry, lineage.LineageFieldEntry)
                ):
                    continue
                if existing_set is None:
                    existing_set = _LineageInputSet(existing_entry.inputs)
                if field_entry.inputs:
                    existing_set.extend(field_entry.inputs)
                self.fields[field_name] = (existing_entry, existing_set)

    def build(self) -> lineage.LineageDatasetEntry:
        merged_inputs = self.inputs.items if self.inputs is not None else None
        merged_fields: dict[str, lineage.LineageFieldEntry] | None = None
        if self.fields is not None:
            merged_fields = {}
            for field_name, (field_entry, input_set) in self.fields.items():
                if input_set is not None and isinstance(field_entry, lineage.LineageFieldEntry):
                    merged_fields[field_name] = attr.evolve(field_entry, inputs=input_set.items)
                else:
                    merged_fields[field_name] = field_entry
        return attr.evolve(self.entry, inputs=merged_inputs, fields=merged_fields)


@attr.define
class DatasetConfig:
    reducing_enabled: bool = False
    disabled_trimmers: list[str] = attr.field(factory=list)
    extra_trimmers: list[str] = attr.field(factory=list)

    def get_dataset_name_trimmers(self) -> list[DatasetNameTrimmer]:
        active: list[DatasetNameTrimmer] = []
        seen_classes: set[type[DatasetNameTrimmer]] = set()

        builtin_trimmers: dict[str, type[DatasetNameTrimmer]] = {
            f"{cls.__module__}.{cls.__name__}": cls for cls in BUILTIN_TRIMMERS
        }

        for fqn in self.disabled_trimmers:
            if fqn not in builtin_trimmers:
                log.warning(
                    "Configured disabled trimmer '%s' does not match any built-in DatasetNameTrimmer.",
                    fqn,
                )

        for fqn, cls in builtin_trimmers.items():
            if fqn in self.disabled_trimmers:
                continue

            if cls not in seen_classes:
                active.append(cls())
                seen_classes.add(cls)

        for fqn in self.extra_trimmers:
            try:
                cls = import_from_string(fqn)
                if not issubclass(cls, DatasetNameTrimmer):
                    log.warning(
                        "Configured trimmer '%s' is not a DatasetNameTrimmer. Skipping.",
                        fqn,
                    )
                    continue

                if cls not in seen_classes:
                    active.append(cls())
                    seen_classes.add(cls)
            except Exception as e:
                log.warning(
                    "Failed to load trimmer '%s': %s. Skipping.",
                    fqn,
                    e,
                    exc_info=log.isEnabledFor(logging.DEBUG),
                )
        return active


@attr.define
class ReducedDataset:
    dataset: Dataset
    original_names: set[str]
    dataset_type: Literal["input", "output"]

    def as_dataset(self) -> Dataset:
        if not self.original_names:
            return self.dataset

        dataset = copy.copy(self.dataset)
        condition = base_subset_dataset.LocationSubsetCondition(locations=sorted(self.original_names))

        if self.dataset_type == "input":
            # copy facets dict to avoid mutating original dataset
            i_facets = dict(getattr(dataset, "inputFacets", None) or {})
            i_facets["subset"] = base_subset_dataset.InputSubsetInputDatasetFacet(inputCondition=condition)

            base_dict = attr.asdict(dataset, recurse=False)
            base_dict.pop("inputFacets", None)
            return InputDataset(**base_dict, inputFacets=i_facets)
        elif self.dataset_type == "output":
            # copy facets dict to avoid mutating original dataset
            o_facets = dict(getattr(dataset, "outputFacets", None) or {})
            o_facets["subset"] = base_subset_dataset.OutputSubsetOutputDatasetFacet(outputCondition=condition)

            base_dict = attr.asdict(dataset, recurse=False)
            base_dict.pop("outputFacets", None)
            return OutputDataset(**base_dict, outputFacets=o_facets)
        return dataset

    def matches(self, other_dataset: Dataset) -> bool:
        return self._identity_matches(other_dataset) and self._facets_match(other_dataset)

    def _identity_matches(self, other_dataset: Dataset) -> bool:
        return self.dataset.namespace == other_dataset.namespace and self.dataset.name == other_dataset.name

    def _facets_match(self, other_dataset: Dataset) -> bool:
        facets = self.dataset.facets or {}
        other_facets = other_dataset.facets or {}
        if facets != other_facets:
            return False

        input_facets = getattr(self.dataset, "inputFacets", None) or {}
        other_input_facets = getattr(other_dataset, "inputFacets", None) or {}
        if input_facets != other_input_facets:
            return False

        output_facets = getattr(self.dataset, "outputFacets", None) or {}
        other_output_facets = getattr(other_dataset, "outputFacets", None) or {}
        if output_facets != other_output_facets:
            return False

        return True


class DatasetReducer:
    def __init__(self, config: DatasetConfig) -> None:
        self.config = config
        self.trimmers = config.get_dataset_name_trimmers()

    def reduce_inputs(self, datasets: list[Any]) -> list[Any]:
        return self._reduce_datasets(datasets, dataset_type="input")

    def reduce_outputs(self, datasets: list[Any]) -> list[Any]:
        datasets = [self._trim_cll_input_dataset_names(ds) for ds in datasets]
        return self._reduce_datasets(datasets, dataset_type="output")

    def reduce_job(self, job: Job) -> Job:
        if not job.facets:
            return job

        lf = job.facets.get("lineage")
        if not isinstance(lf, lineage.LineageJobFacet) or getattr(lf, "_deleted", None) is True:
            return job
        if not lf.entries:
            return job

        changed = False
        reduced_entries: list[lineage.LineageEntry] = []
        merged_by_index: dict[int, _MergedLineageDatasetEntry] = {}
        entry_kinds: dict[int, Literal["empty", "job_only", "other"]] = {}
        dataset_entry_indices: dict[tuple[str, str], list[int]] = {}

        for entry in lf.entries:
            if isinstance(entry, lineage.LineageDatasetEntry):
                if not isinstance(entry.namespace, str) or not isinstance(entry.name, str):
                    reduced_entries.append(entry)
                    continue
                trimmed_name, name_trimmed = self._trim(entry.name)
                new_inputs, inputs_changed = self._trim_lineage_inputs(entry.inputs)
                new_fields, fields_changed = self._trim_lineage_fields(entry.fields)
                if name_trimmed or inputs_changed or fields_changed:
                    changed = True
                    reduced_entry = attr.evolve(
                        entry,
                        name=trimmed_name,
                        inputs=new_inputs,
                        fields=new_fields,
                    )
                else:
                    reduced_entry = entry

                key = (reduced_entry.namespace, reduced_entry.name)
                existing_indices = dataset_entry_indices.setdefault(key, [])
                incoming_kind = self._lineage_entry_input_kind(reduced_entry)
                merged = False
                for existing_idx in existing_indices:
                    existing_acc = merged_by_index.get(existing_idx)
                    existing_kind = existing_acc.input_kind if existing_acc else entry_kinds[existing_idx]
                    if {existing_kind, incoming_kind} == {"empty", "job_only"}:
                        continue
                    existing_entry = reduced_entries[existing_idx]
                    if isinstance(existing_entry, lineage.LineageDatasetEntry):
                        changed = True
                        if existing_acc is None:
                            existing_acc = _MergedLineageDatasetEntry(existing_entry, existing_kind)
                            merged_by_index[existing_idx] = existing_acc
                        existing_acc.merge(reduced_entry, incoming_kind)
                        entry_kinds[existing_idx] = existing_acc.input_kind
                        merged = True
                        break
                if not merged:
                    new_idx = len(reduced_entries)
                    existing_indices.append(new_idx)
                    entry_kinds[new_idx] = incoming_kind
                    reduced_entries.append(reduced_entry)
            elif isinstance(entry, lineage.LineageJobEntry):
                new_inputs, inputs_changed = self._trim_lineage_inputs(entry.inputs)
                if inputs_changed:
                    changed = True
                    reduced_entries.append(attr.evolve(entry, inputs=new_inputs))
                else:
                    reduced_entries.append(entry)
            else:
                reduced_entries.append(entry)

        if not changed:
            return job

        for idx, acc in merged_by_index.items():
            reduced_entries[idx] = acc.build()

        updated_lf = attr.evolve(lf, entries=reduced_entries)
        if updated_lf._schemaURL != lf._schemaURL:
            updated_lf._schemaURL = lf._schemaURL
        updated_facets = dict(job.facets)
        updated_facets["lineage"] = updated_lf
        return attr.evolve(job, facets=updated_facets)

    def _trim_lineage_inputs(
        self, inputs: list[lineage.LineageInput] | None
    ) -> tuple[list[lineage.LineageInput] | None, bool]:
        if not inputs:
            return inputs, False
        changed = False
        seen = _LineageInputSet()
        for inp in inputs:
            if isinstance(inp, lineage.LineageDatasetInput):
                trimmed_name, was_trimmed = self._trim(inp.name)
                if was_trimmed:
                    changed = True
                    inp = attr.evolve(inp, name=trimmed_name)
            if not seen.add(inp):
                changed = True
        return seen.items, changed

    def _trim_lineage_fields(
        self, fields: dict[str, lineage.LineageFieldEntry] | None
    ) -> tuple[dict[str, lineage.LineageFieldEntry] | None, bool]:
        if not fields:
            return fields, False
        changed = False
        result: dict[str, lineage.LineageFieldEntry] = {}
        for field_name, field_entry in fields.items():
            if not isinstance(field_entry, lineage.LineageFieldEntry):
                result[field_name] = field_entry
                continue
            new_inputs, inputs_changed = self._trim_lineage_inputs(field_entry.inputs)
            if inputs_changed and new_inputs is not None:
                changed = True
                result[field_name] = attr.evolve(field_entry, inputs=new_inputs)
            else:
                result[field_name] = field_entry
        return result, changed

    @staticmethod
    def _lineage_entry_input_kind(
        entry: lineage.LineageDatasetEntry,
    ) -> Literal["empty", "job_only", "other"]:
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
                return "other"
        return "job_only" if has_any_input else "empty"

    def _reduce_datasets(
        self, datasets: list[Dataset], dataset_type: Literal["input", "output"]
    ) -> list[Dataset]:
        reduced_datasets: list[ReducedDataset] = []

        for ds in datasets:
            original_name = ds.name
            trimmed_name, name_was_trimmed = self._trim(ds.name)
            ds = attr.evolve(ds, name=trimmed_name)

            reduced = self._find_matching_reduced(ds, reduced_datasets)
            if reduced:
                if name_was_trimmed:
                    reduced.original_names.add(original_name)
            else:
                reduced_datasets.append(
                    ReducedDataset(
                        dataset=ds,
                        original_names={original_name} if name_was_trimmed else set(),
                        dataset_type=dataset_type,
                    )
                )

        return [reduced.as_dataset() for reduced in reduced_datasets]

    def _trim_cll_input_dataset_names(self, dataset: Dataset) -> Dataset:
        if not dataset.facets:
            return dataset

        facets = dataset.facets
        cll = facets.get("columnLineage")
        if not isinstance(cll, column_lineage_dataset.ColumnLineageDatasetFacet):
            return dataset

        dataset = copy.copy(dataset)
        dataset.facets = dict(facets)
        cll = copy.copy(cll)

        if cll.fields:
            cll.fields = dict(cll.fields)
            for field_name, field in cll.fields.items():
                if not field.inputFields:
                    continue
                new_input_fields = list(field.inputFields)
                for i, input_field in enumerate(new_input_fields):
                    trimmed, was_trimmed = self._trim(input_field.name)
                    if was_trimmed:
                        new_input_fields[i] = attr.evolve(input_field, name=trimmed)
                cll.fields[field_name] = attr.evolve(field, inputFields=new_input_fields)

        if cll.dataset:
            new_dataset = list(cll.dataset)
            for i, input_field in enumerate(new_dataset):
                trimmed, was_trimmed = self._trim(input_field.name)
                if was_trimmed:
                    new_dataset[i] = attr.evolve(input_field, name=trimmed)
            cll.dataset = new_dataset

        dataset.facets["columnLineage"] = cll
        return dataset

    def _trim(self, name: str) -> tuple[str, bool]:
        if not isinstance(name, str):
            return name, False
        max_passes = 16
        original_name = name
        was_trimmed = False
        seen: set[str] = {name}

        for _ in range(max_passes):
            trimmed_name = self._apply_trimmers(name)

            if trimmed_name == name:
                return name, was_trimmed

            if trimmed_name in seen:
                log_once.warning(
                    "Cycle detected while trimming dataset name '%s': "
                    "name '%s' was repeated after multiple trimmer passes. "
                    "Stopping trimming process and returning original name.",
                    original_name,
                    trimmed_name,
                )
                return original_name, False

            seen.add(trimmed_name)
            name = trimmed_name
            was_trimmed = True

        log_once.warning(
            "Trimmer loop for dataset name '%s' did not converge after %d passes. "
            "One of the extra trimmers may not be monotonically shortening. "
            "Returning original name.",
            original_name,
            max_passes,
        )
        return original_name, False

    def _apply_trimmers(self, name: str) -> str:
        for trimmer in self.trimmers:
            try:
                name = trimmer.trim(name)
            except Exception as e:
                log_once.warning(
                    "Skipping trimmer '%s' due to an error when trimming dataset name '%s': %s.",
                    f"{trimmer.__class__.__module__}.{trimmer.__class__.__name__}",
                    name,
                    e,
                    exc_info=log_once.isEnabledFor(logging.DEBUG),
                )
                continue
        return name

    @staticmethod
    def _find_matching_reduced(ds: Dataset, reduced_datasets: list[ReducedDataset]) -> ReducedDataset | None:
        for reduced in reduced_datasets:
            if reduced.matches(ds):
                return reduced
        return None
