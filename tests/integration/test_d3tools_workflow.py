"""Synthetic end-to-end coverage for the supported d3tools workflow shape."""

import datetime as dt

from d3tools.config.parsers import workflow_section_from_config
from d3tools.config.workflow_section import WorkflowSection
from d3tools.timestepping import Day, TimeRange

from door.base_downloaders import DOORDownloader
from door.core import (
    DataSource,
    DataSourceRegistry,
    DeliveryRepresentation,
    DownloadResult,
    MonitoringDataItem,
    MonitoringIdentity,
    ProductCapabilities,
    QualifierCapability,
    RepresentationCapabilities,
    SourceCapabilities,
    SupportStatus,
    TimeModel,
)


class _Payload:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


class _Destination:
    def __init__(self):
        self.writes = []

    def write_data(self, data, **kwargs):
        self.writes.append((data, kwargs))


class _SyntheticWorkflowSource(DataSource):
    capabilities = SourceCapabilities(
        source="PHASE2-SYNTHETIC",
        status=SupportStatus.EXPERIMENTAL,
        time_models=(TimeModel.MONITORING,),
        products=(
            ProductCapabilities(
                name="analysis",
                default=True,
                variables=("rain",),
                qualifiers=(QualifierCapability(name="version", values=("v1",)),),
                representations=(
                    RepresentationCapabilities(
                        name="daily",
                        temporal_frequencies=("daily",),
                        reductions={"rain": ("sum",)},
                    ),
                ),
                supports_spatial_subset=True,
            ),
        ),
    )
    requests = []
    payloads = []

    def _fetch(self, request):
        self.requests.append(request)
        payload = _Payload()
        self.payloads.append(payload)

        def items(context):
            yield MonitoringDataItem(
                MonitoringIdentity(
                    source="PHASE2-SYNTHETIC",
                    product=request.product,
                    variables=request.variables,
                    valid_time=Day.from_date(request.time.start),
                    representation=request.representation,
                    qualifiers=request.qualifiers,
                ),
                payload,
                metadata={"synthetic": True},
            )

        return DownloadResult(items)


def test_supported_json_shape_constructs_executes_persists_and_cleans(monkeypatch):
    registry = DataSourceRegistry()
    registry.register("PHASE2-SYNTHETIC", lambda: _SyntheticWorkflowSource)
    monkeypatch.setattr(DOORDownloader, "_new_contract_registry", registry)
    destination = _Destination()
    monkeypatch.setattr(
        "door.base_downloaders.Dataset.from_options",
        lambda options: destination,
    )
    _SyntheticWorkflowSource.requests = []
    _SyntheticWorkflowSource.payloads = []
    section_mapping = {
        "source": "PHASE2-SYNTHETIC",
        "product": "analysis",
        "variables": ["rain"],
        "bounds": [10, 20, 30, 40],
        "destination": {"path": "unused", "filename": "synthetic.tif"},
        "representation": {
            "name": "daily",
            "temporal_frequency": "daily",
            "reductions": {"rain": "sum"},
        },
        "qualifiers": {"version": "v1"},
        "options": {"timeout": 30},
    }
    time_range = TimeRange(dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 2))

    downloader = workflow_section_from_config(
        "door",
        section_mapping,
        build_object=True,
    )
    section = WorkflowSection("Download", "door", section_mapping, downloader)
    run_result = section.run(time_range)

    assert type(downloader) is DOORDownloader
    assert run_result.executed
    assert len(_SyntheticWorkflowSource.requests) == 1
    request = _SyntheticWorkflowSource.requests[0]
    assert request.product == "analysis"
    assert request.variables == ("rain",)
    assert request.time.start == dt.datetime(2024, 1, 1)
    assert request.time.end == dt.datetime(2024, 1, 2)
    assert request.bounds.bbox == (10, 20, 30, 40)
    assert request.representation == DeliveryRepresentation(
        name="daily",
        temporal_frequency="daily",
        reductions={"rain": "sum"},
    )
    assert request.qualifiers == {"version": "v1"}
    assert request.options == {"timeout": 30}
    assert len(destination.writes) == 1
    payload, write_options = destination.writes[0]
    assert write_options["time"] == Day.from_date(dt.datetime(2024, 1, 1))
    assert write_options["variable"] == "rain"
    assert write_options["agg_method"] == "sum"
    assert write_options["version"] == "v1"
    assert write_options["metadata"] == {"synthetic": True}
    assert payload.closed

    assert downloader.get_data(time_range) is None
