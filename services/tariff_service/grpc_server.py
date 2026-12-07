# -*- coding: utf-8 -*-
"""
gRPC Server for TariffService (delivery.tariff.v1.TariffService).
"""

from concurrent import futures
import logging
from typing import Optional

import grpc

from generated import tariff_service_pb2 as pb2
from generated import tariff_service_pb2_grpc as pb2_grpc
from services.common.grpc_config import GRPC_PORTS, abort_with_domain_error
from services.common.logging_config import get_distributed_logger, grpc_server_context
from services.tariff_service.schemas import CalculatePriceInputDTO
from services.tariff_service.service import TariffService

logger = get_distributed_logger("tariff_service")


def _tariff_dto_to_proto(t) -> pb2.TariffItem:
    return pb2.TariffItem(
        tariff_id=str(t.id),
        code=t.code,
        name=t.name,
        base_price=float(t.base_price),
        price_per_kg=float(t.price_per_kg),
        price_per_km=float(t.price_per_km),
        max_delivery_days=int(t.max_delivery_days),
        description=t.description or "",
        urgency_multiplier=float(t.urgency_multiplier),
        is_active=bool(t.is_active),
    )


class TariffGrpcServicer(pb2_grpc.TariffServiceServicer):
    def __init__(self, service: Optional[TariffService] = None) -> None:
        self._service = service or TariffService()

    def CalculatePrice(self, request, context):
        with grpc_server_context(context, "tariff_service", "CalculatePrice"):
            try:
                dto = CalculatePriceInputDTO(
                    tariff_id=request.tariff_id,
                    origin_city=request.origin_city or "Минск",
                    dest_city=request.dest_city or "Брест",
                    distance_km=float(request.distance_km),
                    weight_kg=float(request.weight_kg),
                )
                res = self._service.calculate_price(dto)
                return pb2.CalculatePriceResponse(
                    tariff_id=str(res.tariff_id),
                    tariff_name=res.tariff_name,
                    base_price=float(res.base_price),
                    weight_price=float(res.weight_price),
                    distance_price=float(res.distance_price),
                    total_price=float(res.total_price),
                    estimated_delivery_days=int(res.estimated_delivery_days),
                    estimated_distance_km=float(res.estimated_distance_km),
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def ListActiveTariffs(self, request, context):
        with grpc_server_context(context, "tariff_service", "ListActiveTariffs"):
            try:
                tariffs = self._service.list_active()
                return pb2.ListActiveTariffsResponse(
                    tariffs=[_tariff_dto_to_proto(t) for t in tariffs]
                )
            except Exception as exc:
                abort_with_domain_error(context, exc)

    def GetTariffById(self, request, context):
        with grpc_server_context(context, "tariff_service", "GetTariffById"):
            try:
                t = self._service.get_by_id(request.tariff_id)
                if not t:
                    return pb2.TariffDetailResponse(found=False)
                return pb2.TariffDetailResponse(found=True, tariff=_tariff_dto_to_proto(t))
            except Exception as exc:
                abort_with_domain_error(context, exc)


def create_server(port: Optional[int] = None, max_workers: int = 8) -> grpc.Server:
    bind_port = port or GRPC_PORTS["tariff"]
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=max_workers))
    pb2_grpc.add_TariffServiceServicer_to_server(TariffGrpcServicer(), server)
    server.add_insecure_port(f"0.0.0.0:{bind_port}")
    return server


def serve() -> None:
    logging.basicConfig(level=logging.INFO)
    port = GRPC_PORTS["tariff"]
    server = create_server(port=port)
    server.start()
    logger.info("TariffService gRPC server listening on 0.0.0.0:%s", port)
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
