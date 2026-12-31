package org.vivek.order.service;

import com.trade.orderservice.dag.DAGExecutor;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.vivek.commonmodule.model.DAGResult;
import org.vivek.commonmodule.model.Order;
import org.vivek.commonmodule.model.OrderStatus;
import org.vivek.commonmodule.model.OrderType;
import org.vivek.order.client.MatchingEngineClient;
import org.vivek.order.client.MatchingEngineResponse;
import org.vivek.order.repository.OrderRepository;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.vivek.commonmodule.model.OrderStatus.*;

@ExtendWith(MockitoExtension.class)
class OrderServiceTest {

    @Mock
    private OrderRepository repository;
    @Mock
    private DAGExecutor checks;
    @Mock
    private MatchingEngineClient matching;

    private final Order order = Order.builder().orderId("ORD-1").status(PENDING).quantity(5).build();
    private final CompletableFuture<DAGResult> validation = new CompletableFuture<>();
    private final List<OrderStatus> saved = new ArrayList<>();
    private OrderService service;

    @BeforeEach
    void setUp() {
        service = new OrderService(repository, checks, matching);
        when(checks.execute(order)).thenReturn(validation);
        // The service mutates one Order instance, so capture the status at each save.
        when(repository.save(order)).thenAnswer(invocation -> {
            saved.add(order.getStatus());
            return order;
        });
    }

    @Test
    void rejectionStopsBeforeRouting() {
        service.processOrder(order);
        assertEquals(List.of(VALIDATING), saved);
        validation.complete(DAGResult.builder().allPassed(false).finalReason("risk limit").build());

        assertEquals(List.of(VALIDATING, REJECTED), saved);
        assertEquals("risk limit", order.getRejectionReason());
        verifyNoInteractions(matching);
    }

    @Test
    void exceptionalValidationFailsWithoutRouting() {
        service.processOrder(order);
        validation.completeExceptionally(new IllegalStateException("checks unavailable"));

        assertEquals(List.of(VALIDATING, FAILED), saved);
        assertEquals("checks unavailable", order.getRejectionReason());
        verifyNoInteractions(matching);
    }

    @Test
    void unavailableEngineFailsAfterRouting() {
        when(matching.route(order)).thenReturn(null);
        service.processOrder(order);
        validation.complete(DAGResult.builder().allPassed(true).build());

        assertEquals(List.of(VALIDATING, APPROVED, ROUTED, FAILED), saved);
        assertEquals("MATCHING_ENGINE_UNAVAILABLE", order.getRejectionReason());
    }

    @Test
    void routingExceptionFailsWithoutSavingAFill() {
        when(matching.route(order)).thenThrow(new IllegalStateException("routing failed"));
        service.processOrder(order);
        validation.complete(DAGResult.builder().allPassed(true).build());

        assertEquals(List.of(VALIDATING, APPROVED, ROUTED, FAILED), saved);
        assertEquals("routing failed", order.getRejectionReason());
    }

    @ParameterizedTest
    @CsvSource({
            "LIMIT, 0, 5, PENDING",
            "LIMIT, 2, 3, PARTIALLY_FILLED",
            "LIMIT, 5, 0, EXECUTED",
            "GTD,   0, 5, PENDING",
            "GTD,   2, 3, PARTIALLY_FILLED",
            "GTD,   5, 0, EXECUTED",
            "IOC,   0, 5, CANCELLED",
            "IOC,   5, 0, EXECUTED"
    })
    void persistsEachStepOfMatching(OrderType type, double filled, double remaining, OrderStatus expected) {
        match(type, filled, remaining);

        assertEquals(List.of(VALIDATING, APPROVED, ROUTED, expected), saved);
        assertEquals(remaining, order.getQuantity());
    }

    @Test
    void partiallyFilledIocSavesTheFillBeforeCancellingTheRemainder() {
        match(OrderType.IOC, 2, 3);

        assertEquals(List.of(VALIDATING, APPROVED, ROUTED, PARTIALLY_FILLED, CANCELLED), saved);
        assertEquals(3, order.getQuantity());
    }

    private void match(OrderType type, double filled, double remaining) {
        order.setOrderType(type);
        MatchingEngineResponse response = new MatchingEngineResponse();
        response.setTotalFilled(filled);
        response.setRemainingQty(remaining);
        when(matching.route(order)).thenReturn(response);

        service.processOrder(order);
        assertEquals(List.of(VALIDATING), saved);
        verifyNoInteractions(matching);
        validation.complete(DAGResult.builder().allPassed(true).build());
    }
}
