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
