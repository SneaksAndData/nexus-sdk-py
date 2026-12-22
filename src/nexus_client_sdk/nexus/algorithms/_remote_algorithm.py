"""
Remotely executed algorithm
"""

#  Copyright (c) 2023-2026. ECCO Data & AI and other project contributors.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
#

import base64
import json
from abc import abstractmethod
from functools import partial

from adapta.metrics import MetricsProvider
from adapta.storage.models.formatters import DictJsonSerializationFormat
from adapta.utils.decorators import run_time_metrics_async
from injector import inject

from nexus_client_sdk.models.scheduler import RequestMetadata, SdkCustomRunConfiguration, SdkParentRequest
from nexus_client_sdk.nexus.abstractions.algorithm_cache import InputCache
from nexus_client_sdk.nexus.abstractions.logger_factory import LoggerFactory
from nexus_client_sdk.nexus.abstractions.nexus_object import (
    AlgorithmResult,
    NexusObject,
    TConfiguration,
    TPayload,
)
from nexus_client_sdk.nexus.async_extensions.nexus_scheduler_async_client import NexusSchedulerAsyncClient
from nexus_client_sdk.nexus.core.app_dependencies import Compressor
from nexus_client_sdk.nexus.exceptions import FatalNexusError
from nexus_client_sdk.nexus.input.input_processor import (
    InputProcessor,
)
from nexus_client_sdk.nexus.input.payload_reader import AlgorithmPayload, CompressedPayload


class RemoteAlgorithm(NexusObject[TPayload, AlgorithmResult, TConfiguration]):
    """
    Base class for all algorithm implementations.
    """

    @inject
    def __init__(
        self,
        configuration: TConfiguration,
        metrics_provider: MetricsProvider,
        logger_factory: LoggerFactory,
        remote_client: NexusSchedulerAsyncClient,
        remote_name: str,
        *input_processors: InputProcessor,
        is_hard_dependency: bool = False,
        force_run: bool = True,
        remote_config: SdkCustomRunConfiguration | None = None,
        compressor: Compressor | None = None,
        compress_payload: bool = False,
        cache: InputCache,
    ):
        """
         Initialize a remote algorithm.
        :param metrics_provider: MetricsProvider instance to use. Provided from DI, do not initialize manually.
        :param logger_factory: LoggerFactory instance to use. Provided from DI, do not initialize manually.
        :param remote_client: NexusSchedulerAsyncClient instance to use. Provided from DI, do not initialize manually.
        :param remote_name: Name of the remote algorithm to use.
        :param is_hard_dependency: If set to True, the launched run will set the initiator as Parent. Cancelling or completing the Parent will lead to remote run being aborted. If set to False, no Parent-Child relationship will be created. However, you can still override _generate_tag to retain the parent reference. Defaults to False.
        :param force_run: If set to True, the launch will be made no matter what. If set to False, it will be checked whether remote algorithm tag already exists before spawning to avoid duplicated runs.
        :param input_processors: Inputs to use for payload generation
        :param remote_config: Optional configuration for remote execution
        :param compressor: Optional compressor to use for payload generation. Provided from DI, do not initialize manually.
        :param compress_payload: If set to True, will compress the payload before creating a remote run.
        :param cache: Input cache. Provided from DI, DO NOT initialize manually.
        """
        super().__init__(metrics_provider, logger_factory)
        self._input_processors = input_processors
        self._remote_client = remote_client
        self._remote_name = remote_name
        self._remote_config = remote_config
        self._cache = cache
        self._compressor = compressor
        self._compress_payload = compress_payload
        self._is_hard_dependency = is_hard_dependency
        self._force_run = force_run
        self._configuration = configuration

    @abstractmethod
    def _generate_tag(self, **kwargs) -> str:
        """
        Generates a submission tag.
        """

    def _generate_tag_from_remote_payload(self, payload: AlgorithmPayload, **kwargs) -> str | None:
        """
        Generates a submission tag specific to a remote payload.
        If not implemented by subclass, _generate_tag() is used as tag for all remote algorithm runs.
        """
        return None

    def _generate_remote_config_from_remote_payload(
        self, payload: AlgorithmPayload, **kwargs
    ) -> SdkCustomRunConfiguration | None:
        """
        Generates a SdkCustomRunConfiguration specific to a remote payload.
        If not implemented by subclass, self.__remote_config is used as tag for all remote algorithm runs.
        """
        return None

    @abstractmethod
    def _transform_submission_result(self, request_ids: list[str], tag: str) -> AlgorithmResult:
        """
        Called after submitting a remote run. Use this to enrich your output with remote run id and tag.
        """

    @abstractmethod
    async def _run(self, **kwargs) -> list[AlgorithmPayload]:
        """
        Core logic for this algorithm. Implementing this method is mandatory.
        """

    @property
    def _metric_tags(self) -> dict[str, str]:
        return {"algorithm": self.__class__.alias()}

    def _compress_remote_payload(self, payload: AlgorithmPayload) -> dict:
        """
        Compress the payload using the specified compression algorithm.
        Returns a dict with compressed content and decompression function path.
        """
        if self._compressor is None:
            raise FatalNexusError(
                "Compressor is not configured for remote algorithm payload compression. "
                "Configure using environment variable NEXUS__REMOTE_ALGORITHM__COMPRESSION_IMPORT_PATH "
                "and NEXUS__REMOTE_ALGORITHM__DECOMPRESSION_IMPORT_PATH"
            )

        payload_bytes = payload.to_json().encode(encoding="utf-8")
        encoded_compressed_content = base64.b64encode(self._compressor.compress(payload_bytes))
        return {
            CompressedPayload.CONTENT: encoded_compressed_content.decode("utf-8"),
            CompressedPayload.DECOMPRESSION_IMPORT_PATH: self._compressor.decompressor_import_path,
        }

    async def run(self, **kwargs) -> AlgorithmResult:
        """
        Coroutine that executes the algorithm logic.
        """

        @run_time_metrics_async(
            metric_name="algorithm_run",
            on_finish_message_template="Launched a new remote {algorithm} in {elapsed:.2f}s seconds",
            template_args={
                "algorithm": self.__class__.alias().upper(),
            },
        )
        async def _measured_run(**run_args) -> AlgorithmResult:
            payloads = await self._run(**run_args)
            tag = self._generate_tag(**run_args)

            request_ids = []
            if self._configuration.remote_algorithm.await_execution:
                for payload in payloads:
                    request_id = await self._create_remote_run(
                        payload=payload,
                        tag=self._generate_tag_from_remote_payload(payload=payload, **run_args) or tag,
                        **run_args,
                    )
                    request_ids.append(request_id)

                    self._logger.info(
                        "Awaiting remote run {remote_request_id} for remote algorithm {remote_algorithm}",
                        remote_request_id=request_id,
                        remote_algorithm=self._remote_name,
                    )
                    run_result = await self._remote_client.await_run(
                        request_id=request_id,
                        algorithm=self._remote_name,
                        poll_interval_seconds=self._configuration.remote_algorithm.await_poll_interval_seconds,
                        wait_timeout_seconds=self._configuration.remote_algorithm.await_timeout_seconds,
                    )

                    has_succeeded = self._remote_client.has_succeeded(run_result) if run_result else None
                    if not has_succeeded:
                        self._logger.error(
                            "Remote algorithm {remote_algorithm} run {remote_request_id} did not succeed. Status: {status}, Error: {error}",
                            remote_algorithm=self._remote_name,
                            remote_request_id=request_id,
                            status=run_result.status if run_result else "None",
                            error=run_result.run_error_message if run_result else "None",
                        )
                        if self._configuration.remote_algorithm.raise_on_remote_failure:
                            raise FatalNexusError(
                                f"Remote algorithm {self._remote_name} run {request_id} did not succeed"
                            )
                    else:
                        self._logger.info(
                            "Remote run {remote_request_id} for algorithm {remote_algorithm} completed successfully",
                            remote_request_id=request_id,
                            remote_algorithm=self._remote_name,
                        )
            else:
                request_ids = [
                    await self._create_remote_run(
                        payload=payload,
                        tag=self._generate_tag_from_remote_payload(payload=payload, **run_args) or tag,
                        **run_args,
                    )
                    for payload in payloads
                ]

            return self._transform_submission_result(request_ids, tag)

        results = await self._cache.resolve(*self._input_processors, **kwargs)

        return await partial(
            _measured_run,
            **kwargs,
            **results,
            metric_tags=self._metric_tags,
            metrics_provider=self._metrics_provider,
            logger=self._logger,
        )()

    async def _create_remote_run(self, payload: AlgorithmPayload, tag: str, **run_args) -> str:
        """
        Creates a fork run for the given payload and tag.
        """

        algorithm_parameters = (
            self._compress_remote_payload(payload=payload)
            if self._compress_payload
            else DictJsonSerializationFormat().deserialize(payload.to_json().encode(encoding="utf-8"))
        )

        if not self._force_run:
            run_results = await self._remote_client.get_run_results(tag=tag, algorithm=self._remote_name)

            run_metadata: list[RequestMetadata] = sorted(
                [
                    await self._remote_client.get_request_metadata(
                        request_id=result.request_id, algorithm=self._remote_name
                    )
                    for result in run_results
                ],
                key=lambda x: x.received_at,
            )

            if run_metadata:
                self._logger.info(
                    "Found existing runs with tag {fork_tag} for remote algorithm {remote_algorithm}, reusing the latest "
                    "received one with request_id: {old_request_id}."
                    "\npayload for this request is: {algorithm_parameters}",
                    fork_tag=tag,
                    remote_algorithm=self._remote_name,
                    old_request_id=run_metadata[-1].id,
                    algorithm_parameters=json.dumps(algorithm_parameters),
                )

                return run_metadata[-1].id

        request_id = await self._remote_client.create_run(
            algorithm_parameters=algorithm_parameters,
            algorithm_name=self._remote_name,
            custom_configuration=self._generate_remote_config_from_remote_payload(payload=payload, **run_args)
            or self._remote_config,
            parent_request=SdkParentRequest.create(
                algorithm_name=self._configuration.algorithm_name, request_id=run_args["request_id"]
            )
            if self._is_hard_dependency
            else None,
            tag=tag,
            dry_run=self._configuration.remote_algorithm.dry_run,
        )

        self._logger.info(
            "Fork '{fork_algorithm_name}' to remote algorithm '{remote_algorithm}' successfully created with request id '{fork_request_id}' and tag '{fork_tag}'",
            fork_algorithm_name=self.__class__.alias(),
            remote_algorithm=self._remote_name,
            fork_request_id=request_id,
            fork_tag=tag,
        )

        return request_id
