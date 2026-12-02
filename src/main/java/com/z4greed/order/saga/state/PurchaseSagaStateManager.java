package com.z4greed.order.saga.state;

import com.z4greed.order.dto.PurchaseSagaContextDto;
import com.z4greed.order.entity.OrderEntity;
import com.z4greed.order.entity.PurchaseSagaEntity;
import com.z4greed.order.entity.PurchaseSagaHistoryEntity;
import com.z4greed.order.enums.EventTypeEnum;
import com.z4greed.order.enums.OrderStatusEnum;
import com.z4greed.order.enums.SagaStatusEnum;
import com.z4greed.order.repository.PurchaseSagaHistoryRepository;
import java.time.LocalDateTime;
import java.util.Set;
import org.springframework.stereotype.Component;

@Component
public class PurchaseSagaStateManager {
    // Estados en los que el pago ya no se volverá a intentar, por lo que el token deja de ser necesario.
    private static final Set<SagaStatusEnum> STATUSES_WITHOUT_PENDING_PAYMENT = Set.of(
            SagaStatusEnum.COMPLETED,
            SagaStatusEnum.COMPENSATING,
            SagaStatusEnum.FAILED);

    private final PurchaseSagaHistoryRepository purchaseSagaHistoryRepository;

    public PurchaseSagaStateManager(PurchaseSagaHistoryRepository purchaseSagaHistoryRepository) {
        this.purchaseSagaHistoryRepository = purchaseSagaHistoryRepository;
    }

    // orderStatusEnum puede ser null cuando el paso de la Saga no cambia el estado del pedido.
    public void update(PurchaseSagaContextDto purchaseSagaContextDto, OrderStatusEnum orderStatusEnum, SagaStatusEnum sagaStatusEnum, EventTypeEnum eventTypeEnum, String errorMessage) {
        LocalDateTime updatedAt = LocalDateTime.now();
        OrderEntity orderEntity = purchaseSagaContextDto.orderEntity();
        PurchaseSagaEntity purchaseSagaEntity = purchaseSagaContextDto.purchaseSagaEntity();
        String eventId = purchaseSagaContextDto.event().eventId();

        this.updateOrder(orderEntity, orderStatusEnum, updatedAt);
        this.updateSaga(purchaseSagaEntity, sagaStatusEnum, eventTypeEnum, eventId, errorMessage, updatedAt);
        this.clearPaymentTokenWhenNoLongerNeeded(orderEntity, sagaStatusEnum);
        this.recordHistory(purchaseSagaEntity, eventTypeEnum, eventId, updatedAt);
    }

    private void updateOrder(OrderEntity orderEntity, OrderStatusEnum orderStatusEnum, LocalDateTime updatedAt) {
        if (orderStatusEnum == null) {
            return;
        }
        orderEntity.setStatus(orderStatusEnum);
        orderEntity.setUpdatedAt(updatedAt);
    }

    private void updateSaga(PurchaseSagaEntity purchaseSagaEntity, SagaStatusEnum sagaStatusEnum, EventTypeEnum eventTypeEnum, String eventId, String errorMessage, LocalDateTime updatedAt) {
        String currentStep = eventTypeEnum.getValue();
        purchaseSagaEntity.setStatus(sagaStatusEnum);
        purchaseSagaEntity.setCurrentStep(currentStep);
        purchaseSagaEntity.setLastEventId(eventId);
        purchaseSagaEntity.setErrorMessage(errorMessage);
        purchaseSagaEntity.setUpdatedAt(updatedAt);
        purchaseSagaEntity.setTimedOutAt(null);
    }

    private void clearPaymentTokenWhenNoLongerNeeded(OrderEntity orderEntity, SagaStatusEnum sagaStatusEnum) {
        if (STATUSES_WITHOUT_PENDING_PAYMENT.contains(sagaStatusEnum)) {
            orderEntity.setPaymentToken(null);
        }
    }

    private void recordHistory(PurchaseSagaEntity purchaseSagaEntity, EventTypeEnum eventTypeEnum, String eventId, LocalDateTime createdAt) {
        OrderEntity orderEntity = purchaseSagaEntity.getOrder();

        PurchaseSagaHistoryEntity purchaseSagaHistoryEntity = PurchaseSagaHistoryEntity.builder()
                .purchaseSaga(purchaseSagaEntity)
                .orderId(orderEntity.getId())
                .orderStatus(orderEntity.getStatus())
                .sagaStatus(purchaseSagaEntity.getStatus())
                .eventType(eventTypeEnum)
                .eventId(eventId)
                .errorMessage(purchaseSagaEntity.getErrorMessage())
                .createdAt(createdAt)
                .build();

        this.purchaseSagaHistoryRepository.save(purchaseSagaHistoryEntity);
    }

}
