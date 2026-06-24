from __future__ import annotations

import sys
import signal
import asyncio

from src.domain.model import RuntimeMode
from src.application.context.logging_context import RuntimeLoggingContext
from src.application.context.params_context import RuntimeParamsContext
from src.application.status_managing.manager import StatusManager
from src.application.status_managing.status_model import Status
from src.application.event_handling.internal_event_bus import InternalEventBus
from src.application.event_handling.external_event_bus import ExternalEventBus
from src.application.event_handling.events_model import InternalEventType, ExternalEventType

from src.infrastructure.config.arg_parser import arg_parse
from src.infrastructure.config.config import RuntimeConfig
from src.infrastructure.http.sds_client import SDSHTTPClient
from src.infrastructure.storage.client import StorageClient
from src.infrastructure.strategy_loader.local_loader import LocalStrategyLoader
from src.infrastructure.redis.market_data import RedisMarketDataListener

async def main():
    args = arg_parse()
    config = RuntimeConfig()
    config.env_load()
    storage_client = StorageClient(
        storage_path=config.storage_path, 
        market_data_path=config.market_data_path
    )
    logger = RuntimeLoggingContext(storage_client=storage_client)
    if args.mode == None:        
        internal_event_bus = InternalEventBus()
        sds_client = SDSHTTPClient(
            sds_base_url=config.SDS_base_url,
            deployment_id=config.deployment_id,
            http_timeout=config.http_timeout,
            logger=logger,
            event_bus=internal_event_bus
        )
        status_manager = StatusManager(logger=logger, report_client=sds_client)    
        internal_event_bus.subscribe(InternalEventType.STATUS_CHANGED, status_manager.transform)
        deployment_info = await sds_client.get_deployment_info()
        
        if deployment_info is not None:
            config.runtime_mode = deployment_info.mode
            config.strategy_uri = deployment_info.artifact_uri
            config.strategy_entrypoint = deployment_info.entrypoint
            config.strategy_zipfile_sha256 = deployment_info.artifact_digest

            strategy_loader = LocalStrategyLoader(
                logger=logger, 
                config=config,
                status_manager=status_manager
            )
            strategy_loader.load_strategy()
            
            params= RuntimeParamsContext(
                yaml_path=f"{config.strategy_local_path}/params.yaml",
                logger=logger,
                status_manager=status_manager
            )
            params.set_params(deployment_info.params)            
            status_manager.transform(new_status=Status.STARTING)

            external_event_bus = ExternalEventBus()

            market_data_listener = RedisMarketDataListener(
                event_bus=external_event_bus,
                config=config
            )


        
        sys.exit(0)    

        

if __name__ == "__main__":
    asyncio.run(main())