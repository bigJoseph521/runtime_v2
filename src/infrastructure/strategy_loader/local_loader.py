from __future__ import annotations

import sys

from pathlib import Path
from urllib.parse import urlparse, unquote
from urllib.request import url2pathname
import shutil 


from application.ports.strategy_loader import StrategyLoaderPort
from application.context.logging_context import RuntimeLoggingContext
from application.status_managing.manager import StatusManager
from application.status_managing.status_model import Status
from infrastructure.config.config import RuntimeConfig


from application.strategy_validation.strategy_validate import sha256_check, check_folder_with_mypy

class LocalStrategyLoader(StrategyLoaderPort):
    def __init__(
            self, 
            logger: RuntimeLoggingContext, 
            config: RuntimeConfig,
            status_manager: StatusManager
        ):
        self._strategy_local_path = config.strategy_local_path
        self._strategy_uri = config.strategy_uri
        self._strategy_digest = config.strategy_zipfile_sha256
        self._status_manager= status_manager
        self._logger = logger

    def _resolve_file_path(self, value: str) -> Path:
        parsed = urlparse(value)

        if parsed.scheme == "file":
            return Path(url2pathname(unquote(parsed.path)))

        return Path(value)
    
    def load_strategy(self):
        file_path = self._resolve_file_path(self._strategy_uri)
        if file_path.exists():
            is_valid = sha256_check(file_path=file_path, value=self._strategy_digest)
            if is_valid:
                shutil.unpack_archive(file_path, self._strategy_local_path)
                check_results = check_folder_with_mypy(folder_path= self._strategy_local_path)
                if len(check_results):
                    for result in check_results:
                        self._logger.error(
                            message = "Invalid Strategy code",
                            error_message = result.message,
                            error_type = result.type,
                            file = result.file,
                            row = result.row,
                            column = result.column
                        )
                    self._status_manager.transform(new_status=Status.FAILED)
                else:
                    self._logger.platform_info(
                        message="Strategy File succuessfully installed"
                    )
            else:
                self._logger.platform_error(
                    message="Strategy File is broken"
                )
                self._status_manager.transform(new_status=Status.FAILED)
        else:
            self._logger.platform_error(
                message="Strategy File not exist on the path given by SDS",
                path=str(file_path)
            )
            self._status_manager.transform(new_status=Status.FAILED)



    

