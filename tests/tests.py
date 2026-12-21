__author__ = "Johannes Köster, Manuel Holtgrewe"
__copyright__ = "Copyright 2023, Johannes Köster, Manuel Holtgrewe"
__email__ = "johannes.koester@uni-due.de"
__license__ = "MIT"

import asyncio
import subprocess
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from typing import Optional
import snakemake.common.tests

from snakemake_executor_plugin_cluster_generic import Executor, ExecutorSettings
from snakemake_interface_executor_plugins.settings import ExecutorSettingsBase
from snakemake_interface_common.exceptions import WorkflowError, ApiError


class TestWorkflowsBase(snakemake.common.tests.TestWorkflowsLocalStorageBase):
    def get_executor(self) -> str:
        return "cluster-generic"

    def _get_cmd(self, cmd) -> str:
        return str((Path(__file__).parent / cmd).absolute())

    def _get_executor_settings(self, **kwargs) -> Optional[ExecutorSettingsBase]:
        return ExecutorSettings(submit_cmd=self._get_cmd("qsub.sh"), **kwargs)


class TestWorkflowsNoSubmitCmd(TestWorkflowsBase):
    __test__ = True
    expect_exception = WorkflowError

    def get_executor_settings(self) -> Optional[ExecutorSettingsBase]:
        settings = self._get_executor_settings()
        settings.submit_cmd = None
        return settings


class TestWorkflowsNoStatusCmdNoSharedFs(TestWorkflowsBase):
    __test__ = True
    expect_exception = ApiError

    def get_executor_settings(self) -> Optional[ExecutorSettingsBase]:
        return self._get_executor_settings()

    def get_assume_shared_fs(self) -> bool:
        return False


class TestWorkflowsSubmitCmdOnly(TestWorkflowsBase):
    __test__ = True

    def get_executor_settings(self) -> Optional[ExecutorSettingsBase]:
        return self._get_executor_settings()


class TestWorkflowsCancelCmd(TestWorkflowsBase):
    __test__ = True

    def get_executor_settings(self) -> Optional[ExecutorSettingsBase]:
        return self._get_executor_settings(cancel_cmd=self._get_cmd("qdel.sh"))


class TestWorkflowsStatusCmd(TestWorkflowsBase):
    __test__ = True

    def get_executor_settings(self) -> Optional[ExecutorSettingsBase]:
        return self._get_executor_settings(status_cmd=self._get_cmd("qstatus.sh"))


class TestWorkflowsSidecar(TestWorkflowsBase):
    __test__ = True

    def get_executor_settings(self) -> Optional[ExecutorSettingsBase]:
        return self._get_executor_settings(sidecar_cmd=self._get_cmd("sidecar.sh"))


def test_interrupted_status_command_keeps_job_active():
    executor = SimpleNamespace(
        workflow=SimpleNamespace(
            executor_settings=ExecutorSettings(status_cmd="status")
        ),
        sidecar_vars=None,
        status_cmd_kills=[],
        logger=Mock(),
        status_rate_limiter=nullcontext(),
        report_job_success=Mock(),
    )
    job = SimpleNamespace(external_jobid="42")

    async def poll():
        return [j async for j in Executor.check_active_jobs(executor, [job])]

    interrupted = subprocess.CalledProcessError(-15, "status")
    with patch(
        "subprocess.check_output", side_effect=[interrupted] * 11 + [b"success"]
    ):
        for _ in range(11):
            assert asyncio.run(poll()) == [job]
        executor.logger.info.assert_called_once()
        assert executor.status_cmd_kills == []
        assert asyncio.run(poll()) == []
        executor.report_job_success.assert_called_once_with(job)
