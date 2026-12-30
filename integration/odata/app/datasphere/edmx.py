# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

"""Parse OData v4 EDMX ($metadata) XML into a backend-neutral :class:`DatasetSchema`.

Handles the shape SAP Datasphere returns:
  * ``<EntityType><Key><PropertyRef Name=.../></Key><Property Name=.. Type=.. Nullable=../></EntityType>``
  * business labels via ``<Annotation Term="Common.Label" String=".."/>`` either inline under a
    ``Property`` or in a top-level ``<Annotations Target="NS.Type/Prop">`` block.

Namespaces vary by service, so we match on the *local* tag name (ignoring the XML namespace).
The document comes from a remote server, so it is parsed with ``defusedxml`` (no entity expansion).
"""

from __future__ import annotations

import xml.etree.ElementTree as ET

from defusedxml.ElementTree import fromstring as _safe_fromstring

from app.datasphere.models import Column, DatasetSchema


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _find_all(root: ET.Element, name: str) -> list[ET.Element]:
    return [el for el in root.iter() if _local(el.tag) == name]


def _label_from_annotation(el: ET.Element) -> str | None:
    term = el.get("Term", "")
    if term.split(".")[-1] != "Label":
        return None
    # Value may be a String attribute or a nested <String>text</String>.
    if el.get("String") is not None:
        return el.get("String")
    for child in el:
        if _local(child.tag) == "String":
            return (child.text or "").strip() or None
    return None


def _collect_labels(
    root: ET.Element, entity_type: ET.Element, qualified_names: set[str] | None = None
) -> dict[str, str]:
    labels: dict[str, str] = {}

    # Inline: <Property Name="X"><Annotation Term="Common.Label" String=".."/></Property>
    for prop in _find_all(entity_type, "Property"):
        pname = prop.get("Name")
        if not pname:
            continue
        for ann in _find_all(prop, "Annotation"):
            label = _label_from_annotation(ann)
            if label:
                labels[pname] = label
                break

    # External: <Annotations Target="NS.Type/Prop"><Annotation Term="Common.Label" .../></Annotations>
    # Only targets on the selected entity type count; another type may share a property name.
    type_name = entity_type.get("Name")
    for anns in _find_all(root, "Annotations"):
        target = anns.get("Target", "")
        if "/" not in target:
            continue
        qualified_type, pname = target.rsplit("/", 1)
        if qualified_names:
            if qualified_type not in qualified_names:
                continue
        elif qualified_type.rsplit(".", 1)[-1] != type_name:
            continue
        if pname in labels:
            continue
        for ann in _find_all(anns, "Annotation"):
            label = _label_from_annotation(ann)
            if label:
                labels[pname] = label
                break

    return labels


def parse_edmx(
    xml_text: str,
    entity_type_name: str | None = None,
    *,
    allow_single_entity_type_fallback: bool = False,
) -> DatasetSchema:
    root = _safe_fromstring(xml_text)

    # Map each EntityType to its qualified names (Namespace.Name and Alias.Name)
    # so same-named types in different schemas are not confused.
    qualified: dict[str, ET.Element] = {}
    aliases: dict[str, str] = {}
    entity_types: list[ET.Element] = []
    for schema in _find_all(root, "Schema"):
        namespace = schema.get("Namespace", "")
        alias = schema.get("Alias")
        if alias and namespace:
            aliases[alias] = namespace
        for et in schema:
            if _local(et.tag) != "EntityType" or not et.get("Name"):
                continue
            entity_types.append(et)
            if namespace:
                qualified[f"{namespace}.{et.get('Name')}"] = et
            if alias:
                qualified[f"{alias}.{et.get('Name')}"] = et
    if not entity_types:  # EntityTypes outside a Schema (non-standard documents)
        entity_types = _find_all(root, "EntityType")
    if not entity_types:
        if entity_type_name:
            msg = f"entity type for {entity_type_name!r} not found in EDMX metadata"
            raise ValueError(msg)
        return DatasetSchema(columns=[])

    def resolve(qualified_name: str) -> ET.Element | None:
        if qualified_name in qualified:
            return qualified[qualified_name]
        prefix, _, name = qualified_name.rpartition(".")
        if prefix in aliases:
            return qualified.get(f"{aliases[prefix]}.{name}")
        return None

    entity_type = None
    declared_qualified = False
    if entity_type_name:
        # The name is an entity *set*; the container maps it to its (namespace-qualified) entity type.
        # Datasphere names both the same, so fall back to matching the type name directly.
        type_name = entity_type_name
        for es in _find_all(root, "EntitySet"):
            if es.get("Name") == entity_type_name and es.get("EntityType"):
                declared = es.get("EntityType")
                type_name = declared.rsplit(".", 1)[-1]
                declared_qualified = "." in declared
                entity_type = resolve(declared)
                break
        if entity_type is None:
            for et in entity_types:
                if et.get("Name") != type_name:
                    continue
                # A qualified declared type that does not resolve must not
                # fall back to a same-named type in another namespace. A
                # type with no namespace has none to conflict with.
                if declared_qualified and any(el is et for el in qualified.values()):
                    continue
                entity_type = et
                break
    if entity_type is None:
        single_fallback = allow_single_entity_type_fallback and len(entity_types) == 1
        if entity_type_name and (declared_qualified or not single_fallback):
            # Never fall back to another entity type: that would emit its schema
            # as this dataset's schema. The caller records this as a schema error.
            # The single-type fallback is only for analytical-only assets, whose
            # metadata document describes that one asset under a derived name.
            msg = f"entity type for {entity_type_name!r} not found in EDMX metadata"
            raise ValueError(msg)
        entity_type = entity_types[0]

    # Follow the BaseType chain (parent first), guarding against cycles, so
    # inherited columns and keys are included. A child property overrides a
    # parent property of the same name in place.
    chain: list[ET.Element] = []
    seen: set[int] = set()
    current: ET.Element | None = entity_type
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        chain.append(current)
        base = current.get("BaseType")
        current = resolve(base) if base else None
    chain.reverse()

    key_names: set[str] = set()
    for et in chain:
        for key in et:
            if _local(key.tag) == "Key":
                key_names.update(ref.get("Name") for ref in key if _local(ref.tag) == "PropertyRef" and ref.get("Name"))
    labels: dict[str, str] = {}
    for et in chain:
        names = {q for q, el in qualified.items() if el is et}
        labels.update(_collect_labels(root, et, names or None))

    columns: list[Column] = []
    positions: dict[str, int] = {}
    for et in chain:
        for prop in et:
            if _local(prop.tag) != "Property":
                continue
            name = prop.get("Name")
            if not name:
                continue
            column = Column(
                name=name,
                type=prop.get("Type", "Edm.String"),
                nullable=prop.get("Nullable", "true").lower() != "false",
                is_key=name in key_names,
                description=labels.get(name),
            )
            if name in positions:
                columns[positions[name]] = column
            else:
                positions[name] = len(columns)
                columns.append(column)
    return DatasetSchema(columns=columns)
