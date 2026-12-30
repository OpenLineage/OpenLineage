# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

import pytest

from app.datasphere.edmx import parse_edmx

# Minimal EDMX resembling SAP Datasphere $metadata (with default EDM namespace + external labels).
SAMPLE = """<?xml version="1.0" encoding="utf-8"?>
<edmx:Edmx xmlns:edmx="http://docs.oasis-open.org/odata/ns/edmx" Version="4.0">
  <edmx:DataServices>
    <Schema xmlns="http://docs.oasis-open.org/odata/ns/edm" Namespace="ns">
      <EntityType Name="sap_s4h_IL_A_CostCenter">
        <Key>
          <PropertyRef Name="ControllingArea"/>
          <PropertyRef Name="CostCenter"/>
        </Key>
        <Property Name="ControllingArea" Type="Edm.String" MaxLength="4" Nullable="false"/>
        <Property Name="CostCenter" Type="Edm.String" MaxLength="10" Nullable="false"/>
        <Property Name="LastChangedAt" Type="Edm.DateTimeOffset" Nullable="true"/>
      </EntityType>
      <Annotations Target="ns.sap_s4h_IL_A_CostCenter/ControllingArea">
        <Annotation Term="Common.Label" String="Controlling Area"/>
      </Annotations>
    </Schema>
  </edmx:DataServices>
</edmx:Edmx>
"""


def test_parse_edmx_columns_keys_labels():
    schema = parse_edmx(SAMPLE, entity_type_name="sap_s4h_IL_A_CostCenter")
    assert [c.name for c in schema.columns] == ["ControllingArea", "CostCenter", "LastChangedAt"]

    by_name = {c.name: c for c in schema.columns}
    assert by_name["ControllingArea"].type == "Edm.String"
    assert by_name["ControllingArea"].is_key is True
    assert by_name["ControllingArea"].nullable is False
    assert by_name["ControllingArea"].description == "Controlling Area"

    assert by_name["LastChangedAt"].is_key is False
    assert by_name["LastChangedAt"].nullable is True
    assert {c.name for c in schema.key_columns} == {"ControllingArea", "CostCenter"}


def test_parse_edmx_empty_is_safe():
    assert parse_edmx("<edmx:Edmx xmlns:edmx='x'></edmx:Edmx>").columns == []


def test_external_label_for_other_entity_type_is_ignored():
    xml = SAMPLE.replace(
        "</Schema>",
        """<EntityType Name="Other"><Property Name="CostCenter" Type="Edm.String"/></EntityType>
      <Annotations Target="ns.Other/CostCenter">
        <Annotation Term="Common.Label" String="Wrong Label"/>
      </Annotations>
    </Schema>""",
    )
    schema = parse_edmx(xml, entity_type_name="sap_s4h_IL_A_CostCenter")
    assert {c.name: c.description for c in schema.columns}["CostCenter"] is None


def test_entity_expansion_is_rejected():
    import pytest
    from defusedxml import EntitiesForbidden

    bomb = '<?xml version="1.0"?><!DOCTYPE x [<!ENTITY a "aaaa">]><x>&a;</x>'
    with pytest.raises(EntitiesForbidden):
        parse_edmx(bomb)


def test_unknown_entity_type_raises_instead_of_using_first_type():
    # A renamed/stale entity set must not silently get the first type's schema.
    with pytest.raises(ValueError, match="Suppliers"):
        parse_edmx(SAMPLE, entity_type_name="Suppliers")


def test_named_entity_type_with_no_entity_types_raises():
    with pytest.raises(ValueError, match="Suppliers"):
        parse_edmx("<edmx:Edmx xmlns:edmx='x'></edmx:Edmx>", entity_type_name="Suppliers")


def test_namespace_distinguishes_same_named_types_and_labels():
    xml = """<edmx:Edmx xmlns:edmx='x'><edmx:DataServices>
    <Schema xmlns='y' Namespace='A' Alias='a'><EntityType Name='Order'>
      <Property Name='ACol' Type='Edm.String'/></EntityType>
      <Annotations Target='a.Order/ACol'><Annotation Term='Common.Label' String='A label'/></Annotations>
    </Schema>
    <Schema xmlns='y' Namespace='B'><EntityType Name='Order'>
      <Property Name='BCol' Type='Edm.String'/></EntityType>
      <EntityContainer Name='C'><EntitySet Name='Orders' EntityType='B.Order'/></EntityContainer>
      <Annotations Target='B.Order/BCol'><Annotation Term='Common.Label' String='B label'/></Annotations>
    </Schema></edmx:DataServices></edmx:Edmx>"""
    schema = parse_edmx(xml, entity_type_name="Orders")
    assert [(c.name, c.description) for c in schema.columns] == [("BCol", "B label")]


def test_inherited_columns_and_keys_are_included():
    xml = """<edmx:Edmx xmlns:edmx='x'><edmx:DataServices><Schema xmlns='y' Namespace='N'>
    <EntityType Name='Base'><Key><PropertyRef Name='Id'/></Key>
      <Property Name='Id' Type='Edm.Int64' Nullable='false'/>
      <Property Name='Name' Type='Edm.String'/></EntityType>
    <EntityType Name='Child' BaseType='N.Base'><Key><PropertyRef Name='SubId'/></Key>
      <Property Name='SubId' Type='Edm.Int64'/><Property Name='Name' Type='Edm.String' Nullable='false'/>
    </EntityType></Schema></edmx:DataServices></edmx:Edmx>"""
    schema = parse_edmx(xml, entity_type_name="Child")
    assert [(c.name, c.is_key, c.nullable) for c in schema.columns] == [
        ("Id", True, False),
        ("Name", False, False),
        ("SubId", True, True),
    ]


def test_base_type_cycle_does_not_hang():
    xml = """<edmx:Edmx xmlns:edmx='x'><edmx:DataServices><Schema xmlns='y' Namespace='N'>
    <EntityType Name='A' BaseType='N.B'><Property Name='ACol' Type='Edm.String'/></EntityType>
    <EntityType Name='B' BaseType='N.A'><Property Name='BCol' Type='Edm.String'/></EntityType>
    </Schema></edmx:DataServices></edmx:Edmx>"""
    assert [c.name for c in parse_edmx(xml, entity_type_name="A").columns] == ["BCol", "ACol"]


def test_single_nonmatching_type_still_raises_without_fallback():
    with pytest.raises(ValueError, match="Suppliers"):
        parse_edmx(SAMPLE, entity_type_name="Suppliers", allow_single_entity_type_fallback=False)


def test_unresolved_qualified_entity_set_type_raises_instead_of_short_name_match():
    xml = """<edmx:Edmx xmlns:edmx='x'><edmx:DataServices>
    <Schema xmlns='y' Namespace='A'><EntityType Name='Order'>
      <Property Name='ACol' Type='Edm.String'/></EntityType>
      <EntityContainer Name='C'><EntitySet Name='Orders' EntityType='B.Order'/></EntityContainer>
    </Schema></edmx:DataServices></edmx:Edmx>"""
    with pytest.raises(ValueError, match="Orders"):
        parse_edmx(xml, entity_type_name="Orders")


def test_unresolved_qualified_type_raises_even_with_single_type_fallback():
    xml = """<edmx:Edmx xmlns:edmx='x'><edmx:DataServices>
    <Schema xmlns='y' Namespace='A'><EntityType Name='Order'>
      <Property Name='ACol' Type='Edm.String'/></EntityType>
      <EntityContainer Name='C'><EntitySet Name='Orders' EntityType='B.Order'/></EntityContainer>
    </Schema></edmx:DataServices></edmx:Edmx>"""
    with pytest.raises(ValueError, match="Orders"):
        parse_edmx(xml, entity_type_name="Orders", allow_single_entity_type_fallback=True)


def test_qualified_entity_set_matches_type_without_namespace_by_short_name():
    xml = """<edmx:Edmx xmlns:edmx='x'><edmx:DataServices>
    <Schema xmlns='y'><EntityType Name='Order'>
      <Property Name='ACol' Type='Edm.String'/></EntityType>
      <EntityContainer Name='C'><EntitySet Name='Orders' EntityType='NS.Order'/></EntityContainer>
    </Schema></edmx:DataServices></edmx:Edmx>"""
    schema = parse_edmx(xml, entity_type_name="Orders")
    assert [c.name for c in schema.columns] == ["ACol"]


def test_single_type_fallback_does_not_apply_with_two_types():
    xml = """<edmx:Edmx xmlns:edmx='x'><edmx:DataServices><Schema xmlns='y' Namespace='N'>
    <EntityType Name='A'><Property Name='A' Type='Edm.String'/></EntityType>
    <EntityType Name='B'><Property Name='B' Type='Edm.String'/></EntityType>
    </Schema></edmx:DataServices></edmx:Edmx>"""
    with pytest.raises(ValueError, match="Missing"):
        parse_edmx(xml, entity_type_name="Missing", allow_single_entity_type_fallback=True)


def test_label_on_same_named_type_in_other_namespace_is_not_used():
    xml = """<edmx:Edmx xmlns:edmx='x'><edmx:DataServices>
    <Schema xmlns='y' Namespace='A'><EntityType Name='O'><Property Name='x' Type='Edm.String'/></EntityType>
      <Annotations Target='A.O/x'><Annotation Term='Common.Label' String='A label'/></Annotations>
    </Schema>
    <Schema xmlns='y' Namespace='B'><EntityType Name='O'><Property Name='x' Type='Edm.String'/></EntityType>
      <EntityContainer Name='C'><EntitySet Name='Os' EntityType='B.O'/></EntityContainer>
    </Schema></edmx:DataServices></edmx:Edmx>"""
    schema = parse_edmx(xml, entity_type_name="Os")
    assert [(c.name, c.description) for c in schema.columns] == [("x", None)]


def test_label_on_base_type_via_alias_is_used():
    xml = """<edmx:Edmx xmlns:edmx='x'><edmx:DataServices>
    <Schema xmlns='y' Namespace='N' Alias='al'>
      <EntityType Name='Base'><Property Name='x' Type='Edm.String'/></EntityType>
      <EntityType Name='C' BaseType='al.Base'><Property Name='y' Type='Edm.String'/></EntityType>
      <EntityContainer Name='Container'><EntitySet Name='Cs' EntityType='al.C'/></EntityContainer>
      <Annotations Target='al.Base/x'><Annotation Term='Common.Label' String='Base label'/></Annotations>
    </Schema></edmx:DataServices></edmx:Edmx>"""
    schema = parse_edmx(xml, entity_type_name="Cs")
    assert [(c.name, c.description) for c in schema.columns] == [("x", "Base label"), ("y", None)]


def test_explicit_missing_entity_set_type_raises_even_with_single_type_fallback():
    xml = """<edmx:Edmx xmlns:edmx='x'><edmx:DataServices>
    <Schema xmlns='y' Namespace='N'><EntityType Name='Other'>
      <Property Name='ACol' Type='Edm.String'/></EntityType>
      <EntityContainer Name='C'><EntitySet Name='Orders' EntityType='Missing'/></EntityContainer>
    </Schema></edmx:DataServices></edmx:Edmx>"""
    with pytest.raises(ValueError, match="Orders"):
        parse_edmx(xml, entity_type_name="Orders", allow_single_entity_type_fallback=True)
