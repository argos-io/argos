// Package rpc implements the Driving Adapter translating HTTP/REST, Connect,
// native gRPC, and MCP requests into application Command/Query calls, and
// mapping pure Domain errors via plugin/governance/errmap.
package rpc

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/argos-io/argos/core/codec"
	"github.com/argos-io/argos/core/contract"
	argoserr "github.com/argos-io/argos/core/errors"
	"github.com/argos-io/argos/core/server"
	apporder "github.com/argos-io/argos/examples/ddd_order/internal/application/order"
	domain "github.com/argos-io/argos/examples/ddd_order/internal/domain/order"
	"github.com/argos-io/argos/plugin/governance/errmap"
)

type CreateOrderDTO struct {
	CustomerID string `json:"customer_id"`
	Item       string `json:"item"`
}

type GetOrderDTO struct {
	OrderID string `json:"order_id"`
}

var _ codec.ParamBinder = (*GetOrderDTO)(nil)

func (d *GetOrderDTO) BindParam(src contract.ParamSource, name string, values []string) error {
	if d != nil && src == contract.ParamPath && strings.EqualFold(name, "order_id") && len(values) > 0 {
		d.OrderID = values[0]
	}
	return nil
}

type CancelOrderDTO struct {
	OrderID string `json:"order_id"`
}

var _ codec.ParamBinder = (*CancelOrderDTO)(nil)

func (d *CancelOrderDTO) BindParam(src contract.ParamSource, name string, values []string) error {
	if d != nil && src == contract.ParamPath && strings.EqualFold(name, "order_id") && len(values) > 0 {
		d.OrderID = values[0]
	}
	return nil
}

type OrderViewDTO struct {
	OrderID    string `json:"order_id"`
	CustomerID string `json:"customer_id"`
	Item       string `json:"item"`
	Status     string `json:"status"`
	UpdatedAt  string `json:"updated_at"`
}

func toOrderView(agg *domain.Order) *OrderViewDTO {
	return &OrderViewDTO{
		OrderID:    agg.ID,
		CustomerID: agg.CustomerID,
		Item:       agg.Item,
		Status:     string(agg.Status),
		UpdatedAt:  agg.UpdatedAt.UTC().Format(time.RFC3339),
	}
}

// NewErrorMapper translates pure Domain sentinel errors into canonical Argos errors at the edge.
func NewErrorMapper() *errmap.Mapper {
	return errmap.New(
		errmap.Is(domain.ErrInvalidOrder, argoserr.CodeInvalidArgument,
			errmap.WithRemediation("Provide non-empty customer_id and item."),
		),
		errmap.Is(domain.ErrOrderNotFound, argoserr.CodeNotFound,
			errmap.WithRemediation("Check order_id and retry with an existing order."),
		),
		errmap.Is(domain.ErrOrderAlreadyCanceled, argoserr.CodeFailedPrecondition,
			errmap.WithRemediation("Order is already canceled; no further cancellation is permitted."),
		),
	).WithFallback(argoserr.CodeInternal, "internal order service error")
}

// RegisterOrderService binds CommandService and QueryService to Argos Server operations.
func RegisterOrderService(srv *server.Server, cmd *apporder.CommandService, qry *apporder.QueryService) error {
	createOp := &contract.Operation{
		Service:     "ddd.order.v1.OrderService",
		Name:        "CreateOrder",
		Description: "Create a new order aggregate and emit OrderCreated CloudEvent",
		Pattern:     contract.PatternUnary,
		SideEffect:  contract.SideEffectMutating,
		HTTP:        &contract.HTTPBinding{Method: "POST", Path: "/v1/orders"},
		InputSchema: json.RawMessage(`{"type":"object","required":["customer_id","item"],"properties":{"customer_id":{"type":"string"},"item":{"type":"string"}}}`),
	}
	if err := server.RegisterTypedUnary(srv, createOp, func(ctx context.Context, req *CreateOrderDTO) (*OrderViewDTO, error) {
		agg, err := cmd.CreateOrder(ctx, req.CustomerID, req.Item)
		if err != nil {
			return nil, err
		}
		return toOrderView(agg), nil
	}); err != nil {
		return err
	}

	getOp := &contract.Operation{
		Service:     "ddd.order.v1.OrderService",
		Name:        "GetOrder",
		Description: "Query an order aggregate by order_id",
		Pattern:     contract.PatternUnary,
		SideEffect:  contract.SideEffectReadOnly,
		Idempotent:  true,
		HTTP:        &contract.HTTPBinding{Method: "GET", Path: "/v1/orders/{order_id}"},
		InputSchema: json.RawMessage(`{"type":"object","required":["order_id"],"properties":{"order_id":{"type":"string"}}}`),
	}
	if err := server.RegisterTypedUnary(srv, getOp, func(ctx context.Context, req *GetOrderDTO) (*OrderViewDTO, error) {
		agg, err := qry.GetOrder(ctx, req.OrderID)
		if err != nil {
			return nil, err
		}
		return toOrderView(agg), nil
	}); err != nil {
		return err
	}

	cancelOp := &contract.Operation{
		Service:     "ddd.order.v1.OrderService",
		Name:        "CancelOrder",
		Description: "Cancel an existing order aggregate",
		Pattern:     contract.PatternUnary,
		SideEffect:  contract.SideEffectDestructive,
		HTTP:        &contract.HTTPBinding{Method: "POST", Path: "/v1/orders/{order_id}/cancel"},
		InputSchema: json.RawMessage(`{"type":"object","required":["order_id"],"properties":{"order_id":{"type":"string"}}}`),
	}
	return server.RegisterTypedUnary(srv, cancelOp, func(ctx context.Context, req *CancelOrderDTO) (*OrderViewDTO, error) {
		agg, err := cmd.CancelOrder(ctx, req.OrderID)
		if err != nil {
			return nil, err
		}
		return toOrderView(agg), nil
	})
}
