# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import json
import logging
import os
import warnings
from functools import cached_property
from typing import TYPE_CHECKING, Any, TypeVar, cast

import attr
import yaml
from openlineage.client import constants, event_v2
from openlineage.client.dataset import DatasetConfig, DatasetReducer
from openlineage.client.facet_v2 import (
    environment_variables_run,
    source_code_location_job,
    tags_job,
    tags_run,
)
from openlineage.client.facets import FacetsConfig, SourceCodeLocationConfig
from openlineage.client.filter import Filter, FilterConfig, create_filter
from openlineage.client.git import (
    _find_git_root,
    _git_dir_from_root,
    get_ci_pr_number,
    get_git_branch,
    get_git_project_path,
    get_git_repo_url,
    get_git_tag,
    get_git_version,
)
from openlineage.client.lineage import (
    LineageCompatibility,
    LineageCompatibilityConverter,
    LineageConfig,
)
from openlineage.client.serde import Serde
from openlineage.client.tags import TagsConfig
from openlineage.client.transport import (
    Transport,
    TransportFactory,
    get_default_factory,
)
from openlineage.client.transport.http import HttpConfig, HttpTransport
from openlineage.client.transport.noop import NoopConfig, NoopTransport
from openlineage.client.utils import EnvFloat, EnvInt, deep_merge_dicts, split_into_list

with warnings.catch_warnings():
    warnings.simplefilter("ignore", DeprecationWarning)
    from openlineage.client.run import DatasetEvent, JobEvent, RunEvent

if TYPE_CHECKING:
    from requests import Session
    from requests.adapters import HTTPAdapter


Event_v1 = RunEvent | DatasetEvent | JobEvent
Event_v2 = event_v2.RunEvent | event_v2.DatasetEvent | event_v2.JobEvent
Event = Event_v1 | Event_v2


@attr.define
class OpenLineageClientOptions:
    timeout: float = 5.0
    verify: bool = True
    api_key: str | None = None
    adapter: HTTPAdapter | None = None


@attr.define
class OpenLineageConfig:
    transport: dict[str, Any] | None = attr.field(factory=dict)
    facets: FacetsConfig = attr.field(factory=FacetsConfig)
    filters: list[FilterConfig] = attr.field(factory=list)
    tags: TagsConfig = attr.field(factory=TagsConfig)
    dataset: DatasetConfig = attr.field(factory=DatasetConfig)
    lineage: LineageConfig = attr.field(factory=LineageConfig)

    @classmethod
    def from_dict(cls, params: dict[str, Any]) -> OpenLineageConfig:
        config = cls()
        if "transport" in params:
            config.transport = params["transport"]
        if "facets" in params:
            facets_dict = dict(params["facets"])
            scl_dict = facets_dict.pop("source_code_location", {})
            config.facets = FacetsConfig(
                **facets_dict,
                source_code_location=(
                    SourceCodeLocationConfig(**scl_dict) if scl_dict else SourceCodeLocationConfig()
                ),
            )
        if "filters" in params:
            config.filters = [FilterConfig(**filter_config) for filter_config in params["filters"]]
        if "tags" in params:
            config.tags = TagsConfig(
                job=params["tags"].get("job", {}),
                run=params["tags"].get("run", {}),
            )
        if "dataset" in params:
            ds = dict(params["dataset"])
            ds["disabled_trimmers"] = split_into_list(ds.get("disabled_trimmers", []))
            ds["extra_trimmers"] = split_into_list(ds.get("extra_trimmers", []))
            config.dataset = DatasetConfig(**ds)
        if "lineage" in params and params["lineage"] is not None:
            lineage_params = params["lineage"]
            if isinstance(lineage_params, LineageConfig):
                config.lineage = lineage_params
            elif isinstance(lineage_params, dict):
                config.lineage = LineageConfig(**lineage_params)
            else:
                msg = "Lineage config must be a mapping or LineageConfig."
                raise TypeError(msg)

        return config


log = logging.getLogger(__name__)
_T = TypeVar("_T", bound="OpenLineageClient")
_TagT = TypeVar("_TagT", tags_job.TagsJobFacetFields, tags_run.TagsRunFacetFields)


class OpenLineageClient:
    DYNAMIC_ENV_VARS_PREFIX = "OPENLINEAGE__"
    DEFAULT_URL_TRANSPORT_NAME = "default_http"

    def __init__(  # noqa: PLR0913
        self,
        url: str | None = None,
        options: OpenLineageClientOptions | None = None,
        session: Session | None = None,
        transport: Transport | None = None,
        factory: TransportFactory | None = None,
        *,
        config: dict[str, Any] | None = None,
        source_code_location_dir: str | None = None,
    ) -> None:
        # Look for Git metadata from the selected project folder.
        """Configure event delivery and the directory used for optional source-location discovery."""
        self._source_code_location_dir = source_code_location_dir
        # Set parent's logging level if environment variable is present
        custom_logging_level = os.getenv("OPENLINEAGE_CLIENT_LOGGING", None)
        if custom_logging_level:
            logging.getLogger(__name__.rpartition(".")[0]).setLevel(custom_logging_level)

        if url:
            warnings.warn(
                message="Initializing OpenLineageClient with url, options and session is deprecated.",
                category=DeprecationWarning,
                stacklevel=2,
            )

        # Make config ellipsis - as a guard value to not try to
        # reload yaml each time config is referred to.
        self._config: OpenLineageConfig | None = None

        self.user_defined_config: dict[str, str] | None = config

        self._alias_env_vars()

        self.transport = self._resolve_transport(
            url=url, options=options, session=session, transport=transport, factory=factory
        )
        log.info("OpenLineageClient will use `%s` transport", self.transport.kind)

        self._filters: list[Filter] = []
        for conf in self.config.filters:
            _filter = create_filter(conf)
            if _filter:
                self._filters.append(_filter)

        self._dataset_reducer: DatasetReducer | None = None

    @classmethod
    def from_environment(cls: type[_T]) -> _T:
        warnings.warn(
            message="`OpenLineageClient.from_environment()` is deprecated. Use `OpenLineageClient()`.",
            category=DeprecationWarning,
            stacklevel=2,
        )
        return cls()

    @classmethod
    def from_dict(cls: type[_T], config: dict[str, str]) -> _T:
        warnings.warn(
            message=(
                "Using `from_dict` to set transport is deprecated. "
                "Use `config` parameter to fully configure OpenLineageClient."
            ),
            category=DeprecationWarning,
            stacklevel=2,
        )
        return cls(transport=get_default_factory().create(config=config), config={"transport": config})

    def filter_event(
        self,
        event: Event,
    ) -> Event | None:
        """Filters jobs according to config-defined events"""
        for _filter in self._filters:
            if isinstance(event, (RunEvent, event_v2.RunEvent)) and _filter.filter_event(event) is None:
                return None
        return event

    def emit(self, event: Event) -> None:
        from typing import get_args

        if type(event) not in get_args(Event):
            msg = "`emit` only accepts RunEvent, DatasetEvent, JobEvent classes"
            raise ValueError(msg)

        event = self.add_environment_facets(event)
        event = self.update_event_tags_facets(event)
        event = self.add_source_code_location_facet(event)
        if self.config.dataset.reducing_enabled:
            # Reduce datasets to their canonical form (e.g. "/data/events" instead of
            # "/data/events/dt=2025-09-01"). All subsequent processing (e.g. event filtering)
            # will work on these modified values.
            event = self.reduce_datasets(event)

        if log.isEnabledFor(logging.DEBUG):
            val = Serde.to_json(event).encode("utf-8")
            log.debug("OpenLineageClient will *try* to emit event %s", val)

        if not self.transport:
            log.error("Tried to emit OpenLineage event, but transport is not configured.")
            return
        if self.transport.kind == NoopTransport.kind:
            log.debug("OpenLineage is disabled. No events will be emitted.")
            return
        if self._filters and self.filter_event(event) is None:
            log.debug("OpenLineage event has been filtered out and will not be emitted.")
            return

        if self.config.lineage.compatibility != LineageCompatibility.NONE:
            try:
                converted = self.convert_lineage_compatibility(event)
            except Exception:
                log.warning(
                    "Failed to apply lineage compatibility conversion (%s); emitting original event.",
                    self.config.lineage.compatibility.value,
                    exc_info=log.isEnabledFor(logging.DEBUG),
                )
            else:
                if converted is not event:
                    event = converted
                    if log.isEnabledFor(logging.DEBUG):
                        val = Serde.to_json(event).encode("utf-8")
                        log.debug(
                            "OpenLineageClient converted event for lineage compatibility (%s): %s",
                            self.config.lineage.compatibility.value,
                            val,
                        )

        self.transport.emit(event)
        log.debug("OpenLineage event successfully emitted.")

    def close(self, timeout: float = -1.0) -> bool:
        """
        Closes down the transport until all events are processed or timeout is reached.
        Params:
          timeout: Timeout in seconds. `-1` means to block until last event is processed, 0 means no timeout.

        """
        return self.transport.close(timeout)

    @property
    def config(self) -> OpenLineageConfig:
        """
        Retrieves the OpenLineage configuration.

        This property method returns the content of the OpenLineage YAML config file.
        The configuration is determined by merging sources in the following order of precedence:
        1. User-defined configuration passed to the client constructor.
        2. YAML config file located in one of the following paths:
        - Path specified by the `OPENLINEAGE_CONFIG` environment variable.
        - Current working directory.
        - `$HOME/.openlineage`.
        3. Environment variables with the `OPENLINEAGE__` prefix.
        If the configuration is not already loaded, it will be constructed by merging the above sources.
        In case of a TypeError during the parsing of the configuration, a ValueError will be raised indicating
        that the structure of the config does not match the expected format.
        """
        if self._config is None:
            config_dict: dict[str, Any] = {}
            if self.user_defined_config:
                config_dict = self.user_defined_config
            if config_path := self._find_yaml_config_path():
                config_dict = deep_merge_dicts(self._get_config_file_content(config_path), config_dict)
            if config_from_env_vars := self._load_config_from_env_variables():
                config_dict = deep_merge_dicts(config_from_env_vars, config_dict)
            try:
                self._config = OpenLineageConfig.from_dict(config_dict)
            except TypeError as e:
                # raise exception that structure of the config does not match
                msg = "Failed to parse OpenLineage config."
                raise ValueError(msg) from e
        return self._config

    def _resolve_transport(self, **kwargs: Any) -> Transport:
        """
        Resolves the transport mechanism based on the provided arguments or environment settings.

        This method determines the appropriate transport by executing a sequence of checks:
        1. Verifies if OpenLineage is disabled through environment variable.
        2. Looks for a transport object provided in the arguments.
        3. Attempts to configure the transport from user config, config file or env vars.
        4. Tries to initialize HTTP transport with an url argument (deprecated).
        5. Tries to set up HTTP transport using simple environment variables.
        6. If no configuration is found, defaults to a console transport and logs a warning message.

        Returns:
            The transport object that will be used to send lineage events.
        """
        # 1. Check if OpenLineage is disabled
        if os.getenv("OPENLINEAGE_DISABLED", "").lower().strip() == "true":
            log.info("OpenLineage is disabled. No events will be emitted.")
            return NoopTransport(NoopConfig())

        # 2. Check if transport is provided explicitly as argument
        if kwargs.get("transport"):
            return cast("Transport", kwargs["transport"])

        # 3. Check if transport configuration is provided as config (explicit, file or env vars)
        if self.config.transport and self.config.transport.get("type"):
            factory = cast("TransportFactory", kwargs.get("factory") or get_default_factory())
            return factory.create(self.config.transport)

        # 4. Check legacy HTTP transport initialization with url and options
        if kwargs.get("url"):
            return self._http_transport_from_url(
                url=kwargs["url"], options=kwargs.get("options"), session=kwargs.get("session")
            )

        # 5. Check HTTP transport initialization with simple env variables
        if os.environ.get("OPENLINEAGE_URL"):
            return self._http_transport_from_env_variables()

        # 6. If all else fails, print events to console
        from openlineage.client.transport.console import ConsoleConfig, ConsoleTransport

        log.warning("Couldn't find any OpenLineage transport configuration; will print events to console.")
        return ConsoleTransport(ConsoleConfig())

    @staticmethod
    def _get_config_file_content(config_path: str) -> dict[str, Any]:
        try:
            with open(config_path, encoding="utf-8") as f:
                config: dict[str, Any] | None = yaml.safe_load(f)
                if not config:
                    log.error("Empty OpenLineage config file: `%s`", config_path)
                    return {}
                log.debug("Using content of OpenLineage config file: `%s`", config_path)
                return config
        except Exception:
            log.exception("Couldn't read content of the OpenLineage config file `%s`: ", config_path)
        return {}

    @staticmethod
    def _find_yaml_config_path() -> str | None:
        paths_to_check = (
            # Check OPENLINEAGE_CONFIG env variable
            (os.getenv("OPENLINEAGE_CONFIG", None), True),
            # Check current working directory for `openlineage.yml` file
            (os.path.join(os.getcwd(), "openlineage.yml"), False),
            # Check $HOME/.openlineage dir for `openlineage.yml` file
            (os.path.join(os.path.expanduser("~/.openlineage"), "openlineage.yml"), False),
        )

        for path, verbose in paths_to_check:
            try:
                if path and os.path.isfile(path) and os.access(path, os.R_OK):
                    return path
                if path and verbose:
                    log.debug("OpenLineage config file is missing or not readable: `%s`.", path)
            except Exception:
                # We can get different errors depending on system
                if verbose:
                    log.exception("Couldn't check if OpenLineage config file is readable: `%s`", path)
        return None

    @staticmethod
    def _http_transport_from_env_variables() -> HttpTransport:
        """
        Create HTTP transport from legacy environment variables
        """
        config_dict: dict[str, Any] = {
            "url": os.environ["OPENLINEAGE_URL"],
            "endpoint": os.environ.get("OPENLINEAGE_ENDPOINT", "api/v1/lineage"),
        }
        if api_key := os.environ.get("OPENLINEAGE_API_KEY"):
            config_dict["auth"] = {
                "type": "api_key",
                "apiKey": api_key,
            }
        return HttpTransport(HttpConfig.from_dict(config_dict))

    @staticmethod
    def _http_transport_from_url(
        url: str,
        options: OpenLineageClientOptions | None,
        session: Session | None,
    ) -> HttpTransport:
        if not options:
            options = OpenLineageClientOptions()
        return HttpTransport(
            HttpConfig.from_options(
                url=url,
                options=options,
                session=session,
            ),
        )

    def _alias_env_vars(self) -> None:
        default_transport_name = self.DEFAULT_URL_TRANSPORT_NAME.upper()
        if url := os.environ.get("OPENLINEAGE_URL"):
            if any(
                k.startswith(f"OPENLINEAGE__TRANSPORT__TRANSPORTS__{default_transport_name}")
                for k in os.environ
            ):
                log.debug(
                    "%s already found in environment variables, skipping aliasing OPENLINEAGE_URL",
                    default_transport_name,
                )
                return

            api_key = os.environ.get("OPENLINEAGE_API_KEY")
            endpoint = os.environ.get("OPENLINEAGE_ENDPOINT")

            os.environ[f"OPENLINEAGE__TRANSPORT__TRANSPORTS__{default_transport_name}__TYPE"] = "http"
            os.environ[f"OPENLINEAGE__TRANSPORT__TRANSPORTS__{default_transport_name}__URL"] = url
            if api_key:
                os.environ[f"OPENLINEAGE__TRANSPORT__TRANSPORTS__{default_transport_name}__AUTH"] = (
                    json.dumps(
                        {
                            "type": "api_key",
                            "apiKey": api_key,
                        }
                    )
                )
            if endpoint:
                os.environ[f"OPENLINEAGE__TRANSPORT__TRANSPORTS__{default_transport_name}__ENDPOINT"] = (
                    endpoint
                )

            if os.environ.get("OPENLINEAGE__TRANSPORT__TYPE") == "async_http":
                # Special case - for seamless switch to async transport
                if not os.getenv("OPENLINEAGE__TRANSPORT__URL"):
                    os.environ["OPENLINEAGE__TRANSPORT__URL"] = url
                if api_key and not os.getenv("OPENLINEAGE__TRANSPORT__AUTH"):
                    os.environ["OPENLINEAGE__TRANSPORT__AUTH"] = json.dumps(
                        {
                            "type": "api_key",
                            "apiKey": api_key,
                        }
                    )
                if endpoint and not os.getenv("OPENLINEAGE__TRANSPORT__ENDPOINT"):
                    os.environ["OPENLINEAGE__TRANSPORT__ENDPOINT"] = endpoint

    @classmethod
    def _load_config_from_env_variables(cls) -> dict[str, Any] | None:
        config: dict[str, Any] = {}

        # get os.environ.items only starting with OPENLINEAGE__ prefix and reverse sort
        # to make sure that top-level keys have precedence
        env_vars = sorted(
            filter(lambda k: k[0].startswith(cls.DYNAMIC_ENV_VARS_PREFIX), os.environ.items()), reverse=True
        )

        for env_key, env_value in env_vars:
            keys = env_key[len(cls.DYNAMIC_ENV_VARS_PREFIX) :].split("__")
            cls._insert_into_config(config, keys, cls._parse_env_value(env_key, env_value))

        return config

    @staticmethod
    def _parse_env_value(env_key: str, env_value: str) -> Any:
        """Decode an `OPENLINEAGE__*` value as JSON, falling back to the raw string.

        String-typed settings turn decoded booleans and numbers back into text with
        `config_value_to_str`. Numbers whose JSON text does not round-trip, such as `0.50`, `1e5`
        or `1234e5678` (which decodes to `inf`), are returned as `EnvFloat`/`EnvInt`: numeric
        settings use them as numbers, and string settings such as tag values, API keys or paths
        get the text as written.
        """
        try:
            value = json.loads(env_value)
        except ValueError as err:  # JSONDecodeError, or an int too long to convert
            if any(c in env_value for c in "{}[]"):
                log.warning(
                    "OpenLineage failed to parse value of environment variable `%s` as JSON: `%s`. "
                    "Treating as plain string. Error: %s",
                    env_key,
                    env_value,
                    err,
                )
            return env_value
        if (
            isinstance(value, (int, float))
            and not isinstance(value, bool)
            and json.dumps(value) != env_value.strip()
        ):
            return EnvFloat(value, env_value) if isinstance(value, float) else EnvInt(value, env_value)
        return value

    @staticmethod
    def _insert_into_config(config: dict[str, Any], key_path: list[str], value: str) -> None:
        keys = [key.lower() for key in key_path]

        current = config
        for key in keys[:-1]:
            if key not in current:
                current[key] = {}
            current = current[key]

        # Overwrite if key already exists
        current[keys[-1]] = value

    def add_environment_facets(self, event: Event) -> Event:
        """
        Adds environment variables as facets to the event object.
        """
        if isinstance(event, (RunEvent, event_v2.RunEvent)) and (
            env_vars := self._collect_environment_variables()
        ):
            event.run.facets = event.run.facets or {}

            # Vars the client was configured to collect from the environment
            client_collected_env_vars = [
                environment_variables_run.EnvironmentVariable(name=name, value=value)
                for name, value in env_vars.items()
            ]

            # Vars already provided in the event
            event_env_vars: list[environment_variables_run.EnvironmentVariable] = []
            current_env_vars_facet = event.run.facets.get("environmentVariables")
            if isinstance(current_env_vars_facet, environment_variables_run.EnvironmentVariablesRunFacet):
                event_env_vars = current_env_vars_facet.environmentVariables or []

            # Event-supplied vars take precedence; skip client vars that would overwrite them
            event_env_vars_by_name = {ev.name: ev for ev in event_env_vars}
            additional_env_vars = []
            for client_env_var in client_collected_env_vars:
                if client_env_var.name in event_env_vars_by_name:
                    event_env_var_value = event_env_vars_by_name[client_env_var.name].value
                    if client_env_var.value != event_env_var_value:
                        log.warning(
                            "Environment variable `%s` is already present in the event with value `%s`, "
                            "but the OpenLineage client wanted to set it to `%s`. "
                            "Keeping the event-supplied value `%s`.",
                            client_env_var.name,
                            event_env_var_value,
                            client_env_var.value,
                            event_env_var_value,
                        )
                else:
                    additional_env_vars.append(client_env_var)

            event.run.facets["environmentVariables"] = environment_variables_run.EnvironmentVariablesRunFacet(
                environmentVariables=event_env_vars + additional_env_vars
            )
        return event

    def _collect_environment_variables(self) -> dict[str, str]:
        """
        Collects and returns a dictionary of relevant environment variables.
        """
        filtered_vars = {k: v for k, v in os.environ.items() if k in self.config.facets.environment_variables}
        missing_vars = set(self.config.facets.environment_variables) - set(filtered_vars)
        if missing_vars:
            log.warning(
                "The following environment variables are missing: %s when adding to OpenLineage event",
                missing_vars,
            )
        return filtered_vars

    @property
    def _job_tags(self) -> list[tags_job.TagsJobFacetFields]:
        _default_tags: dict[str, str] = {}
        user_job_tags = [
            tags_job.TagsJobFacetFields(key, value, "USER") for (key, value) in self.config.tags.job.items()
        ]
        default_job_tags = [
            tags_job.TagsJobFacetFields(key, value, "OPENLINEAGE_CLIENT")
            for (key, value) in _default_tags.items()
        ]
        return [*user_job_tags, *default_job_tags]

    @property
    def _run_tags(self) -> list[tags_run.TagsRunFacetFields]:
        _default_tags: dict[str, str] = {"openlineage_client_version": constants.__version__}
        user_run_tags = [
            tags_run.TagsRunFacetFields(key, value, "USER") for (key, value) in self.config.tags.run.items()
        ]
        default_run_tags = [
            tags_run.TagsRunFacetFields(key, value, "OPENLINEAGE_CLIENT")
            for (key, value) in _default_tags.items()
        ]
        return [*user_run_tags, *default_run_tags]

    def update_event_tags_facets(self, event: Event) -> Event:
        """
        Creates or updates job and run tag facets based on user-supplied environment variables
        """
        run_event_types = (RunEvent, event_v2.RunEvent)
        run_and_job_event_types = (RunEvent, event_v2.RunEvent, JobEvent, event_v2.JobEvent)

        if isinstance(event, run_and_job_event_types) and self._job_tags:
            event.job.facets = {} if not event.job.facets else event.job.facets  # Ensure facets exists
            job_tags_facet = event.job.facets.get("tags", tags_job.TagsJobFacet())
            if isinstance(job_tags_facet, tags_job.TagsJobFacet):
                job_tags_facet.tags = self._merge_tags(job_tags_facet.tags, self._job_tags)
                event.job.facets["tags"] = job_tags_facet
            else:
                log.warning("Job facet `tags` is not a TagsJobFacet, skipping adding configured tags")

        if isinstance(event, run_event_types) and self._run_tags:
            event.run.facets = {} if not event.run.facets else event.run.facets  # Ensure facets exists
            run_tags_facet = event.run.facets.get("tags", tags_run.TagsRunFacet())
            if isinstance(run_tags_facet, tags_run.TagsRunFacet):
                run_tags_facet.tags = self._merge_tags(run_tags_facet.tags, self._run_tags)
                event.run.facets["tags"] = run_tags_facet
            else:
                log.warning("Run facet `tags` is not a TagsRunFacet, skipping adding configured tags")

        return event

    @staticmethod
    def _merge_tags(facet_tags: list[_TagT] | None, user_tags: list[_TagT]) -> list[_TagT]:
        """
        Merges user tags into the tags of an existing tag facet
        """

        # Get tags from the facet that will not be updated (Do not have the same key as a user tag)
        user_tag_keys = [tag.key.lower() for tag in user_tags]
        keep_tags: list[_TagT] = []
        if facet_tags is not None:
            keep_tags = [tag for tag in facet_tags if tag.key.lower() not in user_tag_keys]

        # Update tag key for any user tags that should override a facet tag.
        # This preserves case of the facet tag key while updating value and source.
        facet_tag_keys: dict[str, str] = {}
        if facet_tags is not None:
            facet_tag_keys = {tag.key.lower(): tag.key for tag in facet_tags}

        for user_tag in user_tags:
            if user_tag.key.lower() in facet_tag_keys:
                facet_tag_key = facet_tag_keys[user_tag.key.lower()]
                if user_tag.source == "USER":
                    log.info("Overriding integration-supplied tag `%s` with user-supplied tag", facet_tag_key)
                user_tag.key = facet_tag_key

        return keep_tags + user_tags

    @cached_property
    def _source_code_location(self) -> dict[str, str | None] | None:
        """Discover and cache source metadata, honoring configured overrides and the selected project."""
        scl = self.config.facets.source_code_location

        url: str | None = scl.repo_url
        sha: str | None = scl.version
        branch: str | None = scl.branch
        tag: str | None = scl.tag
        pr_number: str | None = scl.pull_request_number

        path = None
        try:
            root = _find_git_root(self._source_code_location_dir)
            git_dir = _git_dir_from_root(root)
            if git_dir:
                if self._source_code_location_dir is not None and root is not None:
                    path = get_git_project_path(self._source_code_location_dir, root)
                if url is None:
                    url = get_git_repo_url(git_dir=git_dir)
                if sha is None:
                    sha = get_git_version(git_dir)
                if branch is None:
                    branch = get_git_branch(git_dir)
                if tag is None:
                    tag = get_git_tag(git_dir)
        except Exception:
            log.warning("Failed to read git metadata for sourceCodeLocation facet", exc_info=True)

        if pr_number is None:
            pr_number = get_ci_pr_number()

        if url is None:
            return None

        return {
            "url": url,
            "version": sha,
            "branch": branch,
            "tag": tag,
            "pullRequestNumber": pr_number,
            "path": path,
        }

    def add_source_code_location_facet(self, event: Event) -> Event:
        """Adds sourceCodeLocation job facet if not already present and not disabled."""
        if self.config.facets.source_code_location.disabled:
            return event
        if not isinstance(event, (RunEvent, event_v2.RunEvent)):
            return event

        scl = self._source_code_location
        if not scl or not scl["url"]:
            return event

        event.job.facets = event.job.facets or {}
        if "sourceCodeLocation" not in event.job.facets:
            event.job.facets["sourceCodeLocation"] = source_code_location_job.SourceCodeLocationJobFacet(
                type="git",
                url=scl["url"],
                repoUrl=scl["url"],
                path=scl["path"],
                version=scl["version"],
                branch=scl["branch"],
                tag=scl["tag"],
                pullRequestNumber=scl["pullRequestNumber"],
            )
        return event

    def reduce_datasets(self, event: Event) -> Event:
        if not self._dataset_reducer:
            self._dataset_reducer = DatasetReducer(self.config.dataset)

        if not isinstance(event, event_v2.RunEvent):
            return event

        new_inputs = self._dataset_reducer.reduce_inputs(event.inputs) if event.inputs else event.inputs
        new_outputs = self._dataset_reducer.reduce_outputs(event.outputs) if event.outputs else event.outputs
        new_job = self._dataset_reducer.reduce_job(event.job) if event.job else event.job
        return attr.evolve(event, job=new_job, inputs=new_inputs, outputs=new_outputs)

    def convert_lineage_compatibility(self, event: Event) -> Event:
        return LineageCompatibilityConverter.convert(event, self.config.lineage.compatibility)
