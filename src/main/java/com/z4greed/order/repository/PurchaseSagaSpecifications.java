package com.z4greed.order.repository;

import com.z4greed.order.entity.PurchaseSagaEntity;
import com.z4greed.order.enums.OrderStatusEnum;
import com.z4greed.order.enums.SagaStatusEnum;
import java.util.Collection;
import org.springframework.data.jpa.domain.Specification;

// Traduce los filtros opcionales de la lista de Sagas a condiciones SQL. Un filtro vacío no restringe nada.
public final class PurchaseSagaSpecifications {

    private PurchaseSagaSpecifications() {
    }

    // Estado de la Saga y del pedido: así se distingue una compra exitosa (COMPLETED + CONFIRMED) de una compensada (COMPLETED + CANCELLED).
    public static Specification<PurchaseSagaEntity> matching(Collection<SagaStatusEnum> statuses, Collection<OrderStatusEnum> orderStatuses) {
        return Specification.<PurchaseSagaEntity>unrestricted()
                .and(sagaStatusIn(statuses))
                .and(orderStatusIn(orderStatuses));
    }

    private static Specification<PurchaseSagaEntity> sagaStatusIn(Collection<SagaStatusEnum> statuses) {
        if (statuses == null || statuses.isEmpty()) {
            return Specification.unrestricted();
        }
        return (root, query, criteriaBuilder) -> root.get("status").in(statuses);
    }

    private static Specification<PurchaseSagaEntity> orderStatusIn(Collection<OrderStatusEnum> orderStatuses) {
        if (orderStatuses == null || orderStatuses.isEmpty()) {
            return Specification.unrestricted();
        }
        return (root, query, criteriaBuilder) -> root.get("order").get("status").in(orderStatuses);
    }
}
